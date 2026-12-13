const express = require('express');
const cors = require('cors');

const app = express();

app.use(cors());
app.use(express.json({ limit: '50mb' }));

const MODEL_DEFAULT = 'gemini-flash-lite-latest';
const MAX_CONTINUATIONS = 3;

app.get('/', (req, res) => {
  res.send('Proxy Gemini Ultra-Rápido Online!');
});

// Extrai texto de mensagens recebidas do formato OpenAI.
function getMessageText(content) {
  if (typeof content === 'string') return content;

  if (Array.isArray(content)) {
    return content
      .filter(item => item.type === 'text')
      .map(item => item.text || '')
      .join('\n');
  }

  return '';
}

// Converte o histórico OpenAI para o formato Gemini.
function buildContents(messages) {
  const contents = [];

  for (const message of messages) {
    if (message.role === 'system' || message.role === 'developer') {
      continue;
    }

    const role = message.role === 'assistant' ? 'model' : 'user';
    const text = getMessageText(message.content);

    if (!text) continue;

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

  return contents;
}

// Lê corretamente os eventos SSE enviados pelo Gemini.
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
          console.error('Erro ao interpretar evento SSE:', error.message);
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

// Envia um trecho no formato compatível com Chat Completions.
function sendChunk(res, text, finishReason = null) {
  res.write(
    `data: ${JSON.stringify({
      choices: [{
        index: 0,
        delta: text ? { content: text } : {},
        finish_reason: finishReason
      }]
    })}\n\n`
  );
}

// Faz uma chamada ao Gemini e devolve os trechos recebidos.
async function generateGemini({
  contents,
  systemInstruction,
  generationConfig,
  safetySettings,
  apiKey,
  model,
  stream,
  signal,
  onText
}) {
  const endpoint = stream
    ? 'streamGenerateContent?alt=sse'
    : 'generateContent';

  const url =
    `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:${endpoint}`;

  const payload = {
    contents,
    generationConfig,
    safetySettings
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

  async function processData(data) {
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
      await processData(data);
    }
  } else {
    const data = await response.json();
    await processData(data);
  }

  return {
    text: fullText,
    finishReason,
    usageMetadata
  };
}

app.post(
  ['/v1/chat/completions', '/chat/completions'],
  async (req, res) => {
    const controller = new AbortController();

    res.on('close', () => {
      if (!res.writableEnded) {
        controller.abort();
      }
    });

    try {
      const messages = req.body.messages || [];

      if (!Array.isArray(messages) || messages.length === 0) {
        return res.status(400).json({
          error: 'O campo messages está vazio ou inválido.'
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

      const model = req.body.model || MODEL_DEFAULT;
      const isStream = req.body.stream === true;

      const contents = buildContents(messages);

      if (contents.length === 0) {
        return res.status(400).json({
          error: 'Não foi encontrada nenhuma mensagem válida.'
        });
      }

      const systemMessages = messages
        .filter(m => m.role === 'system' || m.role === 'developer')
        .map(m => getMessageText(m.content))
        .filter(Boolean);

      const systemInstruction = systemMessages.join('\n\n');

      const requestedTokens = Number(req.body.max_tokens);

      const maxOutputTokens =
        Number.isInteger(requestedTokens) && requestedTokens > 0
          ? Math.min(requestedTokens, 65536)
          : 65536;

      const generationConfig = {
        temperature: req.body.temperature ?? 0.8,
        maxOutputTokens
      };

      const safetySettings = [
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
      ];

      if (isStream) {
        res.setHeader('Content-Type', 'text/event-stream; charset=utf-8');
        res.setHeader('Cache-Control', 'no-cache, no-transform');
        res.setHeader('Connection', 'keep-alive');
        res.setHeader('X-Accel-Buffering', 'no');

        res.flushHeaders?.();
      }

      let finalText = '';
      let finalReason = null;
      let totalUsage = null;

      for (
        let attempt = 0;
        attempt <= MAX_CONTINUATIONS;
        attempt++
      ) {
        const result = await generateGemini({
          contents,
          systemInstruction,
          generationConfig,
          safetySettings,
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

        // Só continua quando o Gemini informa MAX_TOKENS.
        if (finalReason !== 'MAX_TOKENS') {
          break;
        }

        // Não tenta continuar se não recebeu texto.
        if (!result.text) {
          break;
        }

        // Prepara o contexto para continuar a resposta anterior.
        contents.push({
          role: 'model',
          parts: [{ text: result.text }]
        });

        contents.push({
          role: 'user',
          parts: [{
            text:
              'Continue exatamente de onde sua resposta anterior parou. ' +
              'Não repita o conteúdo já escrito, não faça resumo e não reinicie a cena. ' +
              'Continue naturalmente, preservando o contexto, os personagens e o estilo.'
          }]
        });
      }

      if (isStream) {
        const openAIReason =
          finalReason === 'MAX_TOKENS' ? 'length' :
          finalReason === 'SAFETY' ? 'content_filter' :
          'stop';

        sendChunk(res, '', openAIReason);
        res.write('data: [DONE]\n\n');
        return res.end();
      }

      res.json({
        choices: [{
          index: 0,
          message: {
            role: 'assistant',
            content: finalText
          },
          finish_reason:
            finalReason === 'MAX_TOKENS' ? 'length' :
            finalReason === 'SAFETY' ? 'content_filter' :
            'stop'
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
              error: {
                message: error.message
              }
            })}\n\n`
          );

          res.end();
        }

        return;
      }

      res.status(500).json({
        error: error.message
      });
    }
  }
);

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
  console.log(`Proxy Gemini Ultra-Rápido Online na porta ${PORT}`);
});
