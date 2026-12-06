// Checked by `tsc` (CI, job `sdk-clients`), never run: the declarations say what the tests use.
import { Fenced, Forbidden, ForkRefused, Icecore, IcecoreError, Reclaim, SeqMismatch, Deleted, type Journal, type Owner, type Page, type Message, inbox, reply } from '../index.js';
import { StreamIdInUse, createResumableStreamContext, type ResumableStreamContext } from '../resumable-stream.js';

export async function session(url: string, key: string): Promise<string[]> {
  const icecore = new Icecore({ url, key, retries: 3, backoffMs: 100, idleMs: 30_000 });
  const at: { writer: string; epoch: bigint; seq: number } = await icecore.append('acme/s', '{"call":0}');
  await icecore.append('acme/s', new Uint8Array([at.seq]));
  const page: Page = await icecore.read('acme/s', { cursor: '', maxBytes: 1 << 20 });
  const bodies = page.events.map((e) => new TextDecoder().decode(e.body));
  for await (const next of icecore.tail('acme/s', { cursor: page.cursor, signal: AbortSignal.timeout(10) })) {
    bodies.push(String(next.events[0].time_us));
  }
  const w = icecore.writer('acme/coded', { writer: 'w', epoch: 1n });
  const coded: { next_seq: number; epoch: bigint } = await w.append('{"call":1}');
  bodies.push(String(coded.next_seq + w.log.seq), String(coded.epoch));
  const epoch: bigint = page.events[0].epoch;
  bodies.push(String(epoch + 1n));
  const { streams, more } = await icecore.list({ prefix: 'acme/', limit: 10 });
  const used = await icecore.usage({ fromMs: 0 });
  try {
    const below: bigint = (await icecore.delete(streams[0])).deleted_below;
    if (below <= epoch) return [String(below)];
  } catch (e) {
    if (e instanceof Forbidden || (e instanceof IcecoreError && e.status === 503)) return [e.message];
    throw e;
  }
  return more ? bodies : [String(used.stored?.bytes)];
}

export async function owned(url: string, key: string): Promise<string> {
  const icecore = new Icecore({ url, key });
  const o: Owner = await icecore.claim('acme/o', { encode: true });
  const at: { epoch: bigint; seq: number; next_seq: number } = await o.append('{"call":0}', { expectSeq: o.nextSeq, timeUs: 1 });
  const again: Owner = icecore.owner('acme/o', o.epoch, { nextSeq: at.next_seq });
  try {
    await again.append(new Uint8Array([1]));
  } catch (e) {
    if (e instanceof Fenced) return String(e.epoch + 1n);
    if (e instanceof SeqMismatch) return String(e.nextSeq + 1);
    if (e instanceof Deleted) return String(e.deletedBelow);
    if (!(e instanceof Reclaim)) throw e;
  }
  await o.close();
  return String(o.epoch);
}


export async function resumable(url: string, key: string): Promise<string | null> {
  const ctx: ResumableStreamContext = createResumableStreamContext({ icecore: new Icecore({ url, key }), keyPrefix: 'acme/chat', waitUntil: null, idleMs: 1000 });
  const has: null | true | 'DONE' = await ctx.hasExistingStream('c');
  const made: ReadableStream<string> | null = await ctx.resumableStream('c', () => new ReadableStream<string>(), 3);
  const resumed: ReadableStream<string> | null | undefined = await ctx.resumeExistingStream('c');
  await ctx.stop('c');
  const refused: boolean = await ctx.createNewResumableStream('c', () => new ReadableStream<string>()).then(() => false, (e) => e instanceof StreamIdInUse);
  if (refused) return 'refused';
  return has === 'DONE' || !made || !resumed ? null : 'live';
}

export async function journaled(url: string, key: string): Promise<number> {
  const icecore = new Icecore({ url, key });
  const journal: Journal = await icecore.journal('acme/agent');
  const n: number = await journal.step('fetch', async () => 1);
  const page = await (await icecore.claim('acme/o')).read({ from: 0, maxBytes: 1 << 20 });
  const seq: number = page.events[0].seq + page.next_seq;
  return n + seq + Number(journal.epoch % 2n);
}


export async function mailboxes(url: string, key: string): Promise<string> {
  const icecore = new Icecore({ url, key });
  const asker = icecore.requester('acme/agents/c/replies', { cursor: undefined });
  const id: string = await asker.request(inbox('acme', 'a1'), new Uint8Array([1]), { id: 'r-1' });
  const saved: string | undefined = asker.cursor;
  const mailbox = icecore.mailbox('acme', 'a1');
  for (const m of await mailbox.next({ waitMs: 10 })) await icecore.send(m.replyTo, reply(m, 'ok'));
  await mailbox.commit();
  const got: Message | null = await asker.reply(id, { timeoutMs: 10 });
  const page = await icecore.read('acme/agents/c/replies');
  return `${saved}${got?.replyTo}${page.cursor}`;
}

export async function forks(url: string, key: string): Promise<number> {
  const icecore = new Icecore({ url, key });
  try {
    const b: Owner | null = await icecore.fork({ from: 'acme/a', at: 3, to: 'acme/b' });
    return b?.nextSeq ?? 0;
  } catch (e) {
    if (e instanceof ForkRefused && e.code === 'beyond_end') return e.len ?? 0;
    throw e;
  }
}
