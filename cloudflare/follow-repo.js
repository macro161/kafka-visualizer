// The Worker behind https://kafka-visualizer.savickismatas.workers.dev
//
// It serves public/ from the newest commit on master, so a push goes live
// within about a minute without a build or a deploy token. It only works while
// the repository is public. Linking the repository in Cloudflare (Settings >
// Builds) or running "npx wrangler deploy" replaces it with a normal deployment.
const REPO = 'macro161/kafka-visualizer';
const TYPES = {
  html: 'text/html; charset=utf-8', css: 'text/css; charset=utf-8',
  js: 'text/javascript; charset=utf-8', woff2: 'font/woff2', txt: 'text/plain; charset=utf-8',
};

/** Reads the commit that master points to, the same way "git fetch" does. */
async function newestCommit(env) {
  try {
    const res = await fetch(`https://github.com/${REPO}.git/info/refs?service=git-upload-pack`,
      { cf: { cacheEverything: true, cacheTtlByStatus: { '200-299': 60, '300-599': 0 } } });
    const sha = res.ok && (await res.text()).match(/([0-9a-f]{40}) refs\/heads\/master/)?.[1];
    if (sha) return sha;
  } catch { /* GitHub is unreachable: serve the last known version */ }
  return env.FALLBACK_COMMIT;
}

export default {
  async fetch(request, env) {
    if (request.method !== 'GET' && request.method !== 'HEAD') {
      return new Response('Method not allowed', { status: 405 });
    }
    const path = new URL(request.url).pathname;
    const file = path.endsWith('/') ? `${path}index.html` : path;
    const type = TYPES[file.split('.').pop()];
    if (!type || file.includes('..')) return new Response('Not found', { status: 404 });

    const sha = await newestCommit(env);
    const res = await fetch(`https://cdn.jsdelivr.net/gh/${REPO}@${sha}/public${file}`,
      { cf: { cacheEverything: true, cacheTtlByStatus: { '200-299': 86400, '400-599': 0 } } });
    if (!res.ok) return new Response('Not found', { status: res.status === 404 ? 404 : 502 });

    return new Response(request.method === 'HEAD' ? null : res.body, {
      headers: {
        'content-type': type,
        'cache-control': 'public, max-age=60',
        'x-content-type-options': 'nosniff',
        'x-commit': sha,
      },
    });
  },
};
