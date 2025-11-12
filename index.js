export const handler = awslambda.streamifyResponse(async (event, responseStream, context) => {
  const stream = awslambda.HttpResponseStream.from(responseStream, {
    statusCode: 200,
    headers: {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'Access-Control-Allow-Origin': '*',
    },
  });

  const enc = new TextEncoder();
  const write = (s) => stream.write(enc.encode(s));

  // initial greeting
  write(`: connected ${new Date().toISOString()}\n\n`);

  // heartbeat every 15s so intermediaries don’t close the socket
  const heartbeat = setInterval(() => write(`: ping ${Date.now()}\n\n`), 15000);

  // emit a message every second, forever (until timeout or disconnect)
  let i = 0;
  const tick = setInterval(() => {
    write(`event: message\ndata: hello ${i}\n\n`);
    i++;
  }, 1000);

  // graceful stop just before Lambda timeout (default max = 900s)
  const guard = setInterval(() => {
    if (context.getRemainingTimeInMillis() < 2000) {
      write(`event: end\ndata: timeout-approaching\n\n`);
      cleanupAndEnd();
    }
  }, 500);

  // if client disconnects, the stream will close—stop timers
  stream.on?.('close', () => cleanup());     // optional but helpful
  stream.on?.('error', () => cleanup());

  function cleanup() {
    clearInterval(tick);
    clearInterval(heartbeat);
    clearInterval(guard);
  }
  function cleanupAndEnd() {
    cleanup();
    try { stream.end(); } catch {}
  }
});

