const express = require('express');
const cors = require('cors');

const app = express();

app.use(cors());
app.use(express.json({ limit: '50mb' }));

const DEFAULT_MODEL = 'gemini-flash-lite-latest';
const DEFAULT_MAX_TOKENS = 65536;
const MAX_CONTINUATIONS = 3;

app.get('/', (req, res) => {
  res.send('Proxy Gemini Ultra-Rápido Online!');
});

// Diagnóstico temporário: procura campos relacionados a Thinking.
// Não registra mensagens, prompts ou chaves de API.
function findThinkingFields(obj, prefix = '', depth = 0, result = {}) {
  if (!obj || typeof obj !== 'object' || depth > 5) {
    return result;
  }

  for (const [key, value] of Object.entries(obj)) {
    if (key === 'messages') continue;

    const path = prefix ? `${prefix}.${key}` : key;

    if (/think|reason/i.test(key)) {
      if (typeof value === 'string') {
        const normalized = value.toUpperCase();

        result[path] = [
          'OFF',
          'MINIMAL',
          'LOW',
          'MEDIUM',
          'HIGH',
          'MAX',
          'XHIGH',
          'NONE'
        ].includes(normalized)
          ? normalized
          : '[texto omitido]';
      } else if (typeof value === 'number' || typeof value === 'boolean') {
        result[path] = value;
      } else {
        result[path] = '[objeto]';
      }
    }

    if (value && typeof value === 'object') {
      findThinkingFields(value, path, depth + 1, result);
    }
  }

  return result;
}

// Converte o conteúdo recebido do Janitor em texto.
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

// Constrói o histórico no formato exigido pelo Gemini.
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

  // A API Gemini não aceita histórico terminado em model.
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

// Lê os eventos do streaming sem perder blocos recebidos.
async function* readSSE(stream) {
  const reader = stream.getReader();
  const decoder = new TextDecoder('utf-8');

  let buffer = '';

  try {
    while (true) {
      const { done, value } = await reader.read();

      if (done) break;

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

// Envia os pedaços de texto imediatamente ao Janitor.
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

// Realiza uma geração no Gemini.
async function generateGemini(options) {
  const {
    contents,
    systemInstruction,
    generationConfig,
    apiKey,
    model,
    stream,
    signal,
    onText
  } = options;

  const endpoint = stream
    ? 'streamGenerateContent?alt=sse'
    : 'generateContent';

  const url =
    `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:${endpoint}`;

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

  if (systemInstruction) {
    payload.systemInstruction = {
      parts: [{ text: systemInstruction }]
    };
  }

  const response = await fetch(url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'x-goog-api-key': apiKey
    },
    body: JSON.stringify(payload),
    signal
  });

  if (!response.ok) {
    const errorText = await response.text();
    throw new Error(
      `Gemini API ${response.status}: ${errorText}`
    );
  }

  let fullText = '';
  let finishReason = null;
  let usageMetadata = null;

  function processData(data) {
    const candidate = data.candidates?.[0];

    if (candidate) {
      const parts = candidate.content?.parts || [];

      for (const part of parts) {
        if (typeof part.text === 'string' && part.text.length > 0) {
          fullText += part.text;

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
    for await (const data of readSSE(response.body)) {
      processData(data);
    }
  } else {
    const data = await response.json();
    processData(data);
  }

  return {
    text: fullText,
    finishReason,
    usageMetadata
  };
}

// Converte o motivo de encerramento para o formato OpenAI.
function mapFinishReason(reason) {
  if (reason === 'MAX_TOKENS') return 'length';
  if (reason === 'SAFETY') return 'content_filter';
  return 'stop';
}

app.post(
  ['/v1/chat/completions', '/chat/completions'],
  async (req, res) => {
    const controller = new AbortController();

    // Só cancela o Gemini quando o cliente realmente desconectar.
    res.on('close', () => {
      if (!res.writableEnded) {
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

      // DIAGNÓSTICO TEMPORÁRIO
      console.log(
        '[Janitor] Campos recebidos:',
        Object.keys(req.body).filter(
          key => key !== 'messages'
        )
      );

      console.log(
        '[Janitor] Configuração Thinking:',
        JSON.stringify(findThinkingFields(req.body))
      );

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

      const requestedTokens = Number(req.body.max_tokens);

      const maxOutputTokens =
        Number.isInteger(requestedTokens) && requestedTokens > 0
          ? Math.min(requestedTokens, DEFAULT_MAX_TOKENS)
          : DEFAULT_MAX_TOKENS;

      const generationConfig = {
        temperature: req.body.temperature ?? 0.8,
        maxOutputTokens
      };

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

      // Geração inicial + até 3 continuações.
      for (
        let attempt = 0;
        attempt <= MAX_CONTINUATIONS;
        attempt++
      ) {
        const result = await generateGemini({
          contents,
          systemInstruction,
          generationConfig,
          apiKey,
          model,
          stream: isStream,
          signal: controller.signal,
          onText: isStream
            ? text => sendChunk(res, text)
            : null
        });

        finalText += result.text;
        finalReason = result.finishReason;
        totalUsage = result.usageMetadata || totalUsage;

        console.log(
          `Gemini: tentativa ${attempt + 1}, ` +
          `motivo: ${finalReason || 'não informado'}, ` +
          `caracteres: ${result.text.length}`
        );

        // Só continua quando o limite de tokens foi atingido.
        if (finalReason !== 'MAX_TOKENS') {
          break;
        }

        if (!result.text) {
          break;
        }

        // Preserva a resposta anterior e pede apenas a continuação.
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

      console.error('Erro no servidor Gemini:', error);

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
