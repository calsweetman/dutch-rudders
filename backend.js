// Connects the site to Supabase (or runs a demo when config.js is blank).
// Exposes window.clubBackend = { mode, db, auth, readSlips }.
// db mirrors a tiny document store: db.collection(name).onSnapshot(cb, err) and db.doc("name/id").set/update/delete.
{
const cfg = window.CLUB_CONFIG || {};
const live = !!(cfg.supabaseUrl && cfg.supabaseAnonKey && window.supabase);

function makeStore(writeFns) {
  const maps = {}, subs = {};
  const snap = c => ({ docs: Object.entries(maps[c] || {}).map(([id, d]) => ({ id, data: () => d })), metadata: { fromCache: false } });
  const emit = c => (subs[c] || []).forEach(s => s.next(snap(c)));
  const setLocal = (c, id, d) => { (maps[c] = maps[c] || {}); if (d === null) delete maps[c][id]; else maps[c][id] = d; emit(c); };
  const split = p => { const [c, id] = p.split('/'); if (!c || !id || !/^[A-Za-z0-9_-]{1,64}$/.test(id)) throw new TypeError('Bad path ' + p); return [c, id]; };
  const db = {
    collection: c => ({
      onSnapshot(next, error) {
        (subs[c] = subs[c] || []).push({ next, error });
        writeFns.load(c).then(rows => { maps[c] = rows; emit(c); }, e => error && error(e));
        return () => { subs[c] = subs[c].filter(s => s.next !== next); };
      }
    }),
    doc: p => {
      const [c, id] = split(p);
      return {
        set: async d => { await writeFns.set(c, id, d); setLocal(c, id, JSON.parse(JSON.stringify(d))); },
        update: async patch => {
          await writeFns.merge(c, id, patch);
          const cur = { ...((maps[c] || {})[id] || {}) };
          for (const k in patch) cur[k] = (patch[k] && typeof patch[k] === 'object' && !Array.isArray(patch[k]) && cur[k] && typeof cur[k] === 'object') ? { ...cur[k], ...patch[k] } : patch[k];
          setLocal(c, id, cur);
        },
        delete: async () => { await writeFns.del(c, id); setLocal(c, id, null); }
      };
    }
  };
  return { db, setLocal, reloadAll: async () => { for (const c in subs) if (subs[c].length) { try { maps[c] = await writeFns.load(c); emit(c); } catch {} } } };
}

const denied = e => ({ code: 'invalid_argument', message: e?.message || 'Not allowed' });

if (live) {
  const sb = window.supabase.createClient(cfg.supabaseUrl, cfg.supabaseAnonKey);
  const chk = ({ error }) => { if (error) { const m = String(error.message || ''); throw (/permission|policy|JWT|auth/i.test(m) || error.code === '42501') ? denied(error) : { code: 'unavailable', message: m }; } };
  const store = makeStore({
    load: async c => {
      const out = {}; let from = 0;
      for (;;) {
        const { data, error } = await sb.from('docs').select('id,data').eq('collection', c).range(from, from + 999);
        if (error) throw { code: 'unavailable', message: error.message };
        for (const r of data) out[r.id] = r.data;
        if (data.length < 1000) return out;
        from += 1000;
      }
    },
    set: async (c, id, d) => chk(await sb.from('docs').upsert({ collection: c, id, data: d })),
    merge: async (c, id, p) => chk(await sb.rpc('merge_doc', { p_collection: c, p_id: id, p_patch: p })),
    del: async (c, id) => chk(await sb.from('docs').delete().eq('collection', c).eq('id', id))
  });
  let channel = null;
  const listen = () => {
    if (channel) return;
    channel = sb.channel('docs-live').on('postgres_changes', { event: '*', schema: 'public', table: 'docs' }, ev => {
      if (ev.eventType === 'DELETE') { const o = ev.old || {}; if (o.collection && o.id) store.setLocal(o.collection, o.id, null); }
      else { const n = ev.new || {}; if (n.collection && n.id) store.setLocal(n.collection, n.id, n.data); }
    }).subscribe(s => { if (s === 'SUBSCRIBED') store.reloadAll(); });
  };
  // Catch up whenever someone comes back to the tab.
  addEventListener('visibilitychange', () => { if (document.visibilityState === 'visible') store.reloadAll(); });

  const toB64 = f => new Promise((res, rej) => {
    const img = new Image();
    img.onload = () => {
      const s = Math.min(1, 1600 / Math.max(img.width, img.height));
      const cv = document.createElement('canvas'); cv.width = Math.round(img.width * s); cv.height = Math.round(img.height * s);
      cv.getContext('2d').drawImage(img, 0, 0, cv.width, cv.height);
      URL.revokeObjectURL(img.src);
      res({ mime: 'image/jpeg', data: cv.toDataURL('image/jpeg', 0.85).split(',')[1] });
    };
    img.onerror = () => rej({ code: 'image_rejected' });
    img.src = URL.createObjectURL(f);
  });

  window.clubBackend = {
    mode: 'live',
    db: store.db,
    auth: {
      async session() { return (await sb.auth.getSession()).data.session; },
      onChange(cb) { sb.auth.onAuthStateChange((_e, s) => cb(s)); },
      async signIn(email, password) { const { error } = await sb.auth.signInWithPassword({ email, password }); if (error) throw error; },
      async signUp(email, password) { const { data, error } = await sb.auth.signUp({ email, password }); if (error) throw error; return !!data.session; },
      async signOut() { await sb.auth.signOut(); },
      email: async () => (await sb.auth.getUser()).data.user?.email || ''
    },
    startLive: listen,
    async readSlips(files, prompt) {
      const images = await Promise.all([...files].slice(0, 5).map(toB64));
      const { data, error } = await sb.functions.invoke('read-slip', { body: { prompt, images } });
      if (error) {
        let code = 'upstream_error';
        try { const b = await error.context.json(); code = { rate_limited: 'rate_limited', unreadable: 'invalid_json', no_key: 'no_key' }[b.error] || code; } catch {}
        if (/404|not found/i.test(String(error.message))) code = 'no_function';
        throw { code };
      }
      return data?.bets || [];
    }
  };
} else {
  // Demo: everything lives in this browser tab only, starting from the past winners.
  const seed = window.CLUB_DEMO_SEED || [];
  const mem = {};
  for (const r of seed) (mem[r.c] = mem[r.c] || {})[r.id] = r.d;
  const store = makeStore({
    load: async c => ({ ...(mem[c] || {}) }),
    set: async (c, id, d) => { (mem[c] = mem[c] || {})[id] = d; },
    merge: async () => {},
    del: async (c, id) => { if (mem[c]) delete mem[c][id]; }
  });
  window.clubBackend = {
    mode: 'demo',
    db: store.db,
    auth: null,
    startLive() {},
    async readSlips() { throw { code: 'demo' }; }
  };
}
}
