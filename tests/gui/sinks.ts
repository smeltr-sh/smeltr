// Destinations a test stands up in its own process, so rows can flow without Elasticsearch running.
import http from 'node:http';
import type net from 'node:net';
import { gunzipSync } from 'node:zlib';

/** How the fake answers a bulk request. `accept` indexes every document, `refuse` rejects every document for
 * good (a mapping conflict, as a real cluster reports one), `down` drops the connection unanswered, as a cluster that
 * cannot be reached. A 503 would not do: it is a busy cluster, sent again as throttled. */
export type SinkMode = 'accept' | 'refuse' | 'down';

/** A fake Elasticsearch on loopback that answers the Bulk API (`src/io/elastic.rs`) and counts what it took. */
export class FakeElasticsearch {
  /** Documents answered with success. */
  indexed = 0;
  /** Bulk requests seen, whatever the answer. */
  requests = 0;
  /** The documents answered with success, in the order they came. */
  documents: Record<string, unknown>[] = [];
  /** How many documents answered with success each index took. */
  byIndex = new Map<string, number>();
  /** What a destination that creates data streams wrote, by path, such as `_index_template/smeltr-logs`. */
  created = new Map<string, any>();

  private constructor(
    private server: http.Server,
    readonly url: string,
    public mode: SinkMode,
  ) {}

  static async start(mode: SinkMode = 'accept'): Promise<FakeElasticsearch> {
    let sink: FakeElasticsearch;
    const server = http.createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        const body = Buffer.concat(chunks);
        const gzipped = req.headers['content-encoding'] === 'gzip';
        sink.answer(req, (gzipped ? gunzipSync(body) : body).toString(), res);
      });
    });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const { port } = server.address() as net.AddressInfo;
    sink = new FakeElasticsearch(server, `http://127.0.0.1:${port}`, mode);
    return sink;
  }

  private answer(req: http.IncomingMessage, body: string, res: http.ServerResponse) {
    if (req.method !== 'POST' || !req.url?.startsWith('/_bulk')) {
      const answer = this.answerCreating(req.method!, req.url!, body);
      res
        .writeHead(answer ? 200 : 404, { 'content-type': 'application/json' })
        .end(JSON.stringify(answer ?? { error: { reason: 'not found' } }));
      return;
    }
    this.requests++;
    // An action line and a document line per document.
    const lines = body.split('\n').filter((l) => l.trim() !== '');
    const docs = Math.floor(lines.length / 2);
    if (this.mode === 'down') {
      req.socket.destroy();
      return;
    }
    if (this.mode === 'refuse') {
      const item = {
        index: {
          status: 400,
          error: { type: 'mapper_parsing_exception', reason: 'failed to parse field [value]' },
        },
      };
      res
        .writeHead(200, { 'content-type': 'application/json' })
        .end(JSON.stringify({ errors: true, items: Array.from({ length: docs }, () => item) }));
      return;
    }
    this.indexed += docs;
    for (let i = 1; i < lines.length; i += 2) {
      const [action] = Object.values(JSON.parse(lines[i - 1])) as { _index: string }[];
      this.byIndex.set(action._index, (this.byIndex.get(action._index) ?? 0) + 1);
      this.documents.push(JSON.parse(lines[i]));
    }
    res.writeHead(200, { 'content-type': 'application/json' }).end('{"errors":false}');
  }

  /** The answer to a request other than a bulk one, as a cluster would give it if it had only what destinations
   * created (`src/io/elastic_templates.rs`), or null for what it does not have. */
  private answerCreating(method: string, url: string, body: string): object | null {
    const path = decodeURIComponent(url.slice(1).split('?')[0]);
    const [kind, name] = path.split('/');
    const component = (stream: string) => this.created.get(`_component_template/smeltr-${stream}`);
    if (method === 'PUT') {
      this.created.set(path, body ? JSON.parse(body) : {});
      return { acknowledged: true };
    }
    if (name === '_mapping') {
      return { [kind]: component(kind.replace(/^\.ds-/, '')).template };
    }
    switch (kind) {
      case '_resolve': {
        const stream = path.split('/')[2];
        return this.created.has(`_data_stream/${stream}`)
          ? { data_streams: [{ name: stream }] }
          : null;
      }
      case '_data_stream':
        return {
          data_streams: [{ template: `smeltr-${name}`, indices: [{ index_name: `.ds-${name}` }] }],
        };
      case '_component_template': {
        const held = this.created.get(path);
        return held ? { component_templates: [{ component_template: held }] } : null;
      }
      default:
        return {};
    }
  }

  async stop() {
    this.server.closeAllConnections();
    await new Promise((r) => this.server.close(r));
  }
}
