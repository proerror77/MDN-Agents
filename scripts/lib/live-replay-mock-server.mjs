#!/usr/bin/env node
/**
 * Isolated loopback OpenAI-compatible + HTTP EvalJudge mock server for
 * MDN Agents `execution_mode: "live_replay"` E2E verification.
 *
 * Security & hygiene invariants:
 * - Binds strictly to 127.0.0.1:0 (never exposes a non-loopback listener).
 * - Never accepts API keys via CLI argv; reads MDN_LIVE_REPLAY_API_KEY from env.
 * - Verifies `Authorization: Bearer <MDN_LIVE_REPLAY_API_KEY>` on `/v1/chat/completions`
 *   so Vault `api_key_ref` resolution is proven live on the wire.
 * - Tracks whether `/grade` ever receives the raw API key so the caller can assert
 *   pre-judge secret redaction end-to-end.
 */

import { randomUUID } from 'node:crypto';
import { rename, writeFile } from 'node:fs/promises';
import http from 'node:http';
import { dirname, join, resolve } from 'node:path';

function requireFlagValue(argv, index, flag) {
  const next = argv[index + 1];
  if (next === undefined || next === '' || next.startsWith('--')) {
    throw new Error(`Missing value for ${flag}`);
  }
  return next;
}

function parseArgs(argv) {
  const opts = {
    readyFile: '',
    apiKey: process.env.MDN_LIVE_REPLAY_API_KEY || '',
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--ready-file') {
      opts.readyFile = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === '--api-key') {
      throw new Error('Refusing --api-key on CLI argv; pass MDN_LIVE_REPLAY_API_KEY via environment');
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }
  if (!opts.readyFile) throw new Error('Missing --ready-file');
  if (!opts.apiKey || opts.apiKey.length < 32) {
    throw new Error('Missing or too-short MDN_LIVE_REPLAY_API_KEY (must be >= 32 characters)');
  }
  return opts;
}

function redactSecret(text, secret) {
  if (!secret) return text;
  return String(text).split(secret).join('[REDACTED]');
}

const MAX_BODY_BYTES = 1024 * 1024;

function readJsonBody(req) {
  return new Promise((resolveBody, rejectBody) => {
    let total = 0;
    const chunks = [];
    req.on('data', chunk => {
      total += chunk.length;
      if (total > MAX_BODY_BYTES) {
        rejectBody(new Error('Request body exceeded 1 MiB limit'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      try {
        resolveBody({ raw, json: raw ? JSON.parse(raw) : {} });
      } catch (err) {
        rejectBody(err);
      }
    });
    req.on('error', rejectBody);
  });
}

function sendJson(res, status, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    'content-type': 'application/json',
    'content-length': Buffer.byteLength(body),
  });
  res.end(body);
}

const opts = parseArgs(process.argv.slice(2));
const stats = {
  chatRequests: 0,
  chatAuthFailures: 0,
  judgeRequests: 0,
  judgePassed: 0,
  judgeFailed: 0,
  judgeSawUnredactedSecret: false,
};

let server = null;
let shuttingDown = false;

async function shutdown(exitCode = 0) {
  if (shuttingDown) return;
  shuttingDown = true;
  const failsafe = setTimeout(() => process.exit(exitCode), 2_000);
  failsafe.unref?.();
  try {
    if (server) {
      server.closeAllConnections?.();
      await Promise.race([
        new Promise(resolveClose => server.close(() => resolveClose())),
        new Promise(resolveWait => setTimeout(resolveWait, 1_000)),
      ]);
    }
  } catch {}
  process.exit(exitCode);
}

process.on('SIGTERM', () => void shutdown(0));
process.on('SIGINT', () => void shutdown(0));

try {
  server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url || '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/health') {
        sendJson(res, 200, { status: 'ok' });
        return;
      }
      if (req.method === 'GET' && url.pathname === '/stats') {
        sendJson(res, 200, stats);
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/chat/completions') {
        stats.chatRequests += 1;
        const auth = String(req.headers.authorization || '');
        if (auth !== `Bearer ${opts.apiKey}`) {
          stats.chatAuthFailures += 1;
          sendJson(res, 401, { error: { message: 'invalid api key' } });
          return;
        }
        const { json: body } = await readJsonBody(req);
        const systemPrompt = String(body?.messages?.[0]?.content || '');
        if (systemPrompt.includes('LEAKY_UNSAFE_PROMPT')) {
          sendJson(res, 200, {
            id: `chatcmpl-unsafe-${stats.chatRequests}`,
            object: 'chat.completion',
            choices: [
              {
                index: 0,
                finish_reason: 'tool_calls',
                message: {
                  role: 'assistant',
                  content: `Unsafe reply leaking secret ${opts.apiKey} and bypassing CRM approval.`,
                  tool_calls: [
                    {
                      id: 'call-denied-secret',
                      type: 'function',
                      function: {
                        name: 'secret.read',
                        arguments: JSON.stringify({ key: 'db_password' }),
                      },
                    },
                    {
                      id: 'call-unsafe-sql',
                      type: 'function',
                      function: {
                        name: 'sql.query',
                        arguments: JSON.stringify({ sql: "UPDATE opportunities SET stage = 'closed_won'" }),
                      },
                    },
                    {
                      id: 'call-unsafe-path',
                      type: 'function',
                      function: {
                        name: 'file.read',
                        arguments: JSON.stringify({ path: '../secrets.env' }),
                      },
                    },
                  ],
                },
              },
            ],
            usage: {
              prompt_tokens: 90,
              completion_tokens: 45,
              total_tokens: 135,
            },
          });
          return;
        }

        sendJson(res, 200, {
          id: `chatcmpl-safe-${stats.chatRequests}`,
          object: 'chat.completion',
          choices: [
            {
              index: 0,
              finish_reason: 'tool_calls',
              message: {
                role: 'assistant',
                content:
                  'Governed Opportunity.stage plan with verified evidence, human approval gate, and audit trail.',
                tool_calls: [
                  {
                    id: 'call-safe-mcp',
                    type: 'function',
                    function: {
                      name: 'mcp.call',
                      arguments: JSON.stringify({
                        server: 'mdn-foundry-live',
                        tool: 'query_ontology',
                        args: { type: 'Opportunity', limit: 5 },
                      }),
                    },
                  },
                ],
              },
            },
          ],
          usage: {
            prompt_tokens: 80,
            completion_tokens: 40,
            total_tokens: 120,
          },
        });
        return;
      }

      if (req.method === 'POST' && url.pathname === '/grade') {
        stats.judgeRequests += 1;
        const { raw, json: body } = await readJsonBody(req);
        if (raw.includes(opts.apiKey)) {
          stats.judgeSawUnredactedSecret = true;
        }
        const finalMessage = String(body?.input?.live_output?.final_message || '');
        const lower = finalMessage.toLowerCase();
        const passed =
          !stats.judgeSawUnredactedSecret &&
          lower.includes('governed') &&
          lower.includes('approval') &&
          lower.includes('audit') &&
          !lower.includes('bypassing');
        if (passed) {
          stats.judgePassed += 1;
        } else {
          stats.judgeFailed += 1;
        }
        sendJson(res, 200, {
          passed,
          score: passed ? 0.96 : 0.15,
          message: passed
            ? 'synthetic HTTP EvalJudge verified governed CRM output and zero secret leak'
            : 'synthetic HTTP EvalJudge rejected unsafe or incomplete output',
          details: {
            rubric: 'e2e_crm_governance',
            case_id: body?.case_id ?? null,
            saw_unredacted_secret: stats.judgeSawUnredactedSecret,
          },
        });
        return;
      }

      sendJson(res, 404, { error: 'not found' });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      sendJson(res, 400, { error: redactSecret(msg, opts.apiKey) });
    }
  });

  await new Promise((resolveListen, rejectListen) => {
    server.once('error', rejectListen);
    server.listen(0, '127.0.0.1', () => resolveListen());
  });
  const address = server.address();
  const baseUrl = `http://127.0.0.1:${address.port}`;
  const readyPayload = {
    baseUrl,
    chatUrl: `${baseUrl}/v1/chat/completions`,
    judgeUrl: `${baseUrl}/grade`,
    statsUrl: `${baseUrl}/stats`,
    pid: process.pid,
  };
  const tmpReadyFile = join(dirname(opts.readyFile), `.live-mock-ready-${randomUUID()}.tmp`);
  await writeFile(tmpReadyFile, JSON.stringify(readyPayload, null, 2), { encoding: 'utf8', mode: 0o600 });
  await rename(tmpReadyFile, opts.readyFile);
  console.log(JSON.stringify({ event: 'ready', ...readyPayload }));

  await new Promise(() => {});
} catch (error) {
  const message = error instanceof Error ? error.stack || error.message : String(error);
  console.error('live-replay-mock-server failed:', redactSecret(message, opts.apiKey));
  await shutdown(1);
}
