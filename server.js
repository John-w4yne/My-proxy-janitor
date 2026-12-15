const express = require('express');
const cors = require('cors');
const { performance } = require('node:perf_hooks');
const crypto = require('crypto');

const app = express();

app.use(cors());
app.use(express.json({ limit: '50mb' }));

const DEFAULT_MODEL = 'gemini-flash-lite-latest';
const DEFAULT_MAX_TOKENS = 65536;
const MAX_CONTINUATIONS = 3;
const CACHE_TTL_SECONDS = 3600; // 1 hora
const MIN_CHARS_FOR_CACHE = 3000; // só cria cache se as instruções forem grandes

let requestCounter = 0;

// Armazena os caches em memória: model -> { name, expiresAt, hash }
const cacheStore = new Map();

app.get('/', (req, res) => {
  res.send('Proxy Gemini Ultra-Rápido Online!');
});

function getText(content) {
  if (typeof content === 'string') return content;

  if (Array.isArray(content)) {
    return content
      .filter(item => item.type === 'text')
      .map(item => item.text || '')
      .join('\n');
  }

  return '';
}

function buildContents(messages) {
  const contents = [];

  for (const message of messages) {
    if (
      message.role === 'system' ||
      message.role === 'developer'
    ) {
      continue;
    }

    const text = getText(message.content);
    if (!text) continue;

    const role =
      message.role === 'assistant' ? 'model' : 'user';

    const last = contents[contents.length - 1];

    if (last && last.role === role) {
      last.parts[0].text += '\n\n' + text;
    } else {
      contents.push({
        role,
        parts: [{ text }]
      });
    }
  }

  if (
    contents.length > 0 &&
    contents[contents.length - 1].role === 'model'
  ) {
    contents.push({
      role: 'user',
      parts: [{
        text: 'Continue a conversa naturalmente, considerando todo o contexto anterior.'
      }]
    });
  }

  return contents;
}

function hashText(text) {
  return crypto.createHash('sha256').update(text).digest('hex');
}

async function getOrCreateCache(apiKey, model, systemInstruction) {
  if (!systemInstruction || systemInstruction.length < MIN_CHARS_FOR_CACHE) {
    return null;
  }

  const hash = hashText(systemInstruction);
  const now = Date.now();
  const existing = cacheStore.get(model);

  // Se já existe um cache válido com o mesmo conteúdo, reutiliza
  if (
    existing &&
    existing.hash === hash &&
    existing.expiresAt > now + 60000 // ainda tem pelo menos 1 minuto
  ) {
    return existing.name;
  }

  // Cria um novo cache
  const url = 'https://generativelanguage.googleapis.com/v1beta/cachedContents';

  const body = {
    model: `models/${model}`,
    systemInstruction: {
      parts: [{ text: systemInstruction }]
    },
    ttl: `${CACHE_TTL_SECONDS}s`
  };

  const response = await fetch(url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'x-goog-api-key': apiKey
    },
    body: JSON.stringify(body)
  });

  if (!response.ok) {
    const errorText = await response.text();
    console.error(`[CACHE] Falha ao criar cache: ${response.status} - ${errorText}`);
    return null; // em caso de erro, segue sem cache
  }

  const data = await response.json();
  const cacheName = data.name; // exemplo: "cachedContents/abc123"

  cacheStore.set(model, {
    name: cacheName,
    hash,
    expiresAt: now + (CACHE_TTL_SECONDS * 1000)
  });

  console.log(`[CACHE] Novo cache criado para o modelo ${model}: ${cacheName}`);

  return cacheName;
}

async function* readSSE(stream, onFirstByte) {
  const reader = stream.getReader();
  const decoder = new TextDecoder('utf-8');

  let buffer = '';
  let firstByteLogged = false;

  try {
    while (true) {
      const { done, value } = await reader.read();

      if (done) break;

      if (!firstByteLogged) {
        firstByteLogged = true;
        if (onFirstByte) onFirstByte();
      }

      buffer += decoder.decode(value, { stream: true });

      const events = buffer.split(/\r?\n\r?\n/);
      buffer = events.pop() || '';

      for (const event of events) {
        const data = event
          .split(/\r?\n/)
          .filter(line => line.startsWith('data:'))
          .map(line => line.slice(5).trim())
          .join('\n');

        if (!data || data === '[DONE]') continue;

        try {
          yield JSON.parse(data);
        } catch (error) {
          console.error('Erro ao interpretar SSE:', error.message);
        }
      }
    }

    buffer += decoder.decode();

    if (buffer.trim()) {
      const data = buffer
        .split(/\r?\n/)
        .filter(line => line.startsWith('data:'))
        .map(line => line.slice(5).trim())
        .join('\n');

      if (data && data !== '[DONE]') {
        try {
          yield JSON.parse(data);
        } catch (error) {
          console.error('Erro no último evento SSE:', error.message);
        }
      }
    }
  } finally {
    reader.releaseLock();
  }
}

function sendChunk(res, text, finishReason = null) {
  const chunk = {
    choices: [{
      index: 0,
      delta: text ? { content: text } : {},
      finish_reason: finishReason
    }]
  };

  res.write(`data: ${JSON.stringify(chunk)}\n\n`);
}

function logUsage(prefix, usage) {
  if (!usage) {
    console.log(`${prefix} Uso de tokens não informado.`);
    return;
  }

  const input = usage.promptTokenCount ?? 0;
  const cached = usage.cachedContentTokenCount ?? 0;
  const thoughts = usage.thoughtsTokenCount ?? 0;
  const output = usage.candidatesTokenCount ?? 0;

  const percentage = input > 0
    ? ((cached / input) * 100).toFixed(1)
    : '0.0';

  console.log(
    `${prefix} Diagnóstico de tokens: ` +
    `entrada=${input} | ` +
    `cache=\( {cached} ( \){percentage}%) | ` +
    `pensamento=${thoughts} | ` +
    `saída=${output} | ` +
    `total=${usage.totalTokenCount ?? 'N/D'}`
  );
}

async function generateGemini(options) {
  const {
    contents,
    systemInstruction,
    cachedContent,
    generationConfig,
    apiKey,
    model,
    stream,
    signal,
    onText,
    trace,
    attempt
  } = options;

  const endpoint = stream
    ? 'streamGenerateContent?alt=sse'
    : 'generateContent';

  const url =
    `https://generativelanguage.googleapis.com/v1beta/models/\( {encodeURIComponent(model)}: \){endpoint}`;

  const payload = {
    contents,
    generationConfig,
    safetySettings: [
      {
        category: 'HARM_CATEGORY_HARASSMENT',
        threshold: 'BLOCK_NONE'
      },
      {
        category: 'HARM_CATEGORY_HATE_SPEECH',
        threshold: 'BLOCK_NONE'
      },
      {
        category: 'HARM_CATEGORY_SEXUALLY_EXPLICIT',
        threshold: 'BLOCK_NONE'
      },
      {
        category: 'HARM_CATEGORY_DANGEROUS_CONTENT',
        threshold: 'BLOCK_NONE'
      }
    ]
  };

  // Se tiver cache válido, usa ele. Senão, manda o systemInstruction normal.
  if (cachedContent) {
    payload.cachedContent = cachedContent;
  } else if (systemInstruction) {
    payload.systemInstruction = {
      parts: [{ text: systemInstruction }]
    };
  }

  const prefix = `[REQ ${trace.id} | tentativa ${attempt}]`;
  const fetchStart = performance.now();

  console.log(
    `${prefix} T2 - Iniciando chamada ao Gemini. ` +
    `Tempo desde chegada: ${Math.round(fetchStart - trace.start)} ms` +
    (cachedContent ? ` | Usando cache: ${cachedContent}` : ' | Sem cache')
  );

  const response = await fetch(url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'x-goog-api-key': apiKey
    },
    body: JSON.stringify(payload),
    signal
  });

  const headersTime = performance.now();

  console.log(
    `${prefix} T3 - Cabeçalhos recebidos do Gemini. ` +
    `Espera da chamada: ${Math.round(headersTime - fetchStart)} ms | ` +
    `Total: ${Math.round(headersTime - trace.start)} ms | ` +
    `HTTP ${response.status}`
  );

  if (!response.ok) {
    const errorText = await response.text();
    throw new Error(
      `Gemini API ${response.status}: ${errorText}`
    );
  }

  let fullText = '';
  let finishReason = null;
  let usageMetadata = null;
  let firstTextLogged = false;

  function processData(data) {
    const candidate = data.candidates?.[0];

    if (candidate) {
      const parts = candidate.content?.parts || [];

      for (const part of parts) {
        if (typeof part.text === 'string' && part.text.length > 0) {
          fullText += part.text;

          if (!firstTextLogged) {
            firstTextLogged = true;

            const now = performance.now();

            console.log(
              `${prefix} T4 - Primeiro texto recebido do Gemini. ` +
              `Desde chamada: ${Math.round(now - fetchStart)} ms | ` +
              `Desde chegada: ${Math.round(now - trace.start)} ms`
            );
          }

          if (onText) {
            onText(part.text);
          }
        }
      }

      if (candidate.finishReason) {
        finishReason = candidate.finishReason;
      }
    }

    if (data.usageMetadata) {
      usageMetadata = data.usageMetadata;
    }

    if (data.promptFeedback?.blockReason) {
      finishReason = 'SAFETY';
    }
  }

  if (stream) {
    let firstByteLogged = false;

    for await (const data of readSSE(response.body, () => {
      if (firstByteLogged) return;

      firstByteLogged = true;

      const now = performance.now();

      console.log(
        `${prefix} Primeiro dado SSE recebido. ` +
        `Desde chamada: ${Math.round(now - fetchStart)} ms | ` +
        `Desde chegada: ${Math.round(now - trace.start)} ms`
      );
    })) {
      processData(data);
    }
  } else {
    const data = await response.json();
    processData(data);
  }

  logUsage(prefix, usageMetadata);

  return {
    text: fullText,
    finishReason,
    usageMetadata
  };
}

function mapFinishReason(reason) {
  if (reason === 'MAX_TOKENS') return 'length';
  if (reason === 'SAFETY') return 'content_filter';
  return 'stop';
}

app.post(
  ['/v1/chat/completions', '/chat/completions'],
  async (req, res) => {
    const trace = {
      id: ++requestCounter,
      start: performance.now()
    };

    const prefix = `[REQ ${trace.id}]`;

    console.log(
      `${prefix} T1 - Requisição recebida do Janitor.`
    );

    const controller = new AbortController();

    res.on('close', () => {
      if (!res.writableEnded) {
        console.log(`${prefix} Cliente desconectou. Abortando chamada.`);
        controller.abort();
      }
    });

    try {
      const messages = req.body.messages;

      if (!Array.isArray(messages) || messages.length === 0) {
        return res.status(400).json({
          error: 'Mensagens ausentes ou inválidas.'
        });
      }

      const authHeader = req.headers.authorization || '';

      const apiKey =
        authHeader.replace(/^Bearer\s+/i, '').trim() ||
        process.env.GEMINI_API_KEY;

      if (!apiKey) {
        return res.status(401).json({
          error: 'API Key do Gemini não configurada.'
        });
      }

      const model = req.body.model || DEFAULT_MODEL;
      const isStream = req.body.stream === true;

      const contents = buildContents(messages);

      if (contents.length === 0) {
        return res.status(400).json({
          error: 'Nenhuma mensagem válida encontrada.'
        });
      }

      const systemInstruction = messages
        .filter(m =>
          m.role === 'system' || m.role === 'developer'
        )
        .map(m => getText(m.content))
        .filter(Boolean)
        .join('\n\n');

      const systemChars = systemInstruction.length;

      const conversationChars = contents.reduce(
        (total, item) =>
          total + item.parts.reduce(
            (sum, part) => sum + (part.text?.length || 0),
            0
          ),
        0
      );

      console.log(
        `${prefix} Diagnóstico do prompt: ` +
        `mensagens=${messages.length} | ` +
        `instruções=${systemChars} caracteres | ` +
        `histórico=${conversationChars} caracteres | ` +
        `total=${systemChars + conversationChars} caracteres`
      );

      // Tenta obter ou criar cache das instruções
      let cachedContent = null;
      try {
        cachedContent = await getOrCreateCache(apiKey, model, systemInstruction);
      } catch (err) {
        console.error(`${prefix} Erro ao gerenciar cache:`, err.message);
      }

      const requestedTokens = Number(req.body.max_tokens);

      const maxOutputTokens =
        Number.isInteger(requestedTokens) && requestedTokens > 0
          ? Math.min(requestedTokens, DEFAULT_MAX_TOKENS)
          : DEFAULT_MAX_TOKENS;

      const generationConfig = {
        temperature: req.body.temperature ?? 0.8,
        maxOutputTokens
      };

      const normalizedModel = model.toLowerCase();

      // Somente Flash-Lite recebe HIGH.
      // Flash permanece no pensamento automático/padrão.
      if (normalizedModel.includes('flash-lite')) {
        generationConfig.thinkingConfig = {
          thinkingLevel: 'HIGH'
        };
      }

      const thinkingLevel =
        generationConfig.thinkingConfig?.thinkingLevel || 'automático/padrão';

      console.log(
        `${prefix} Modelo: ${model} | Thinking: ${thinkingLevel} | ` +
        `Streaming: ${isStream}`
      );

      if (isStream) {
        res.setHeader(
          'Content-Type',
          'text/event-stream; charset=utf-8'
        );
        res.setHeader(
          'Cache-Control',
          'no-cache, no-transform'
        );
        res.setHeader('Connection', 'keep-alive');
        res.setHeader('X-Accel-Buffering', 'no');

        res.flushHeaders?.();
      }

      let finalText = '';
      let finalReason = null;
      let totalUsage = null;

      let firstJanitorTextLogged = false;

      for (
        let attempt = 0;
        attempt <= MAX_CONTINUATIONS;
        attempt++
      ) {
        const result = await generateGemini({
          contents,
          systemInstruction,
          cachedContent,
          generationConfig,
          apiKey,
          model,
          stream: isStream,
          signal: controller.signal,
          trace,
          attempt: attempt + 1,

          onText: isStream
            ? text => {
                if (!firstJanitorTextLogged) {
                  firstJanitorTextLogged = true;

                  const now = performance.now();

                  console.log(
                    `${prefix} T5 - Primeiro texto enviado ao Janitor. ` +
                    `Desde chegada: ${Math.round(now - trace.start)} ms`
                  );
                }

                sendChunk(res, text);
              }
            : null
        });

        finalText += result.text;
        finalReason = result.finishReason;
        totalUsage = result.usageMetadata || totalUsage;

        console.log(
          `${prefix} Gemini: tentativa ${attempt + 1}, ` +
          `motivo: ${finalReason || 'não informado'}, ` +
          `caracteres: ${result.text.length}`
        );

        if (finalReason !== 'MAX_TOKENS') {
          break;
        }

        if (!result.text) {
          break;
        }

        contents.push({
          role: 'model',
          parts: [{ text: result.text }]
        });

        contents.push({
          role: 'user',
          parts: [{
            text:
              'Continue exatamente de onde sua resposta anterior parou. ' +
              'Não repita o conteúdo anterior, não resuma e não reinicie a cena. ' +
              'Preserve o contexto, os personagens e o estilo da conversa.'
          }]
        });
      }

      if (isStream) {
        sendChunk(res, '', mapFinishReason(finalReason));
        res.write('data: [DONE]\n\n');
        return res.end();
      }

      return res.json({
        choices: [{
          index: 0,
          message: {
            role: 'assistant',
            content: finalText
          },
          finish_reason: mapFinishReason(finalReason)
        }],
        usage: totalUsage
      });

    } catch (error) {
      if (error.name === 'AbortError') {
        return;
      }

      console.error(
        `${prefix} Erro no servidor Gemini:`,
        error
      );

      if (res.headersSent) {
        if (!res.writableEnded) {
          res.write(
            `data: ${JSON.stringify({
              error: { message: error.message }
            })}\n\n`
          );

          res.end();
        }

        return;
      }

      return res.status(500).json({
        error: error.message
      });
    }
  }
);

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
  console.log(
    `Proxy Gemini Ultra-Rápido Online na porta ${PORT}`
  );
});
