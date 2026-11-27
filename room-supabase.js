/* Excited State: live rooms on Supabase Realtime.
   Implements the same small room API the game uses on claude.ai
   (join → presence / onPeers / leave).

   Supabase allows each client only 5 Presence updates per 30 s, so:
   - Presence carries who is in the room (nick, avatar, host flag), which rarely changes.
   - Everything else (game state, answers, scores, the flask) goes over Broadcast.
   No accounts and nothing stored: a room only exists while people are in it. */
(function () {
  var CFG = window.ES_SUPABASE || {};
  var PRES_KEYS = ['nick', 'av', 'host', 'hostSince'];
  var PRES_MAX = 4, PRES_WINDOW = 31000; // stay under 5 per 30 s
  var BC_GAP = 120;                       // min ms between this client's broadcasts
  function dbg() { if (window.ES_DEBUG) console.log.apply(console, ['[room]'].concat([].slice.call(arguments))); }
  function clone(o) { return JSON.parse(JSON.stringify(o)); }
  function meaningful(v) {
    if (v == null || v === false || v === 0 || v === '') return false;
    if (Array.isArray(v)) return v.length > 0;
    return true;
  }

  window.__esMockRoom = (async function () {
    if (!CFG.url || !CFG.key || !window.supabase) return null;
    var sb;
    try {
      sb = window.supabase.createClient(CFG.url, CFG.key, {
        auth: { persistSession: false, autoRefreshToken: false },
        realtime: { params: { eventsPerSecond: 20 } }
      });
    } catch (e) { return null; }
    var myId = Math.random().toString(36).slice(2, 10) + Date.now().toString(36);

    async function join(name) {
      var topic = 'es:' + name;
      var ch = null, listeners = [], errHandlers = [], left = false, everJoined = false;
      var pres = {}, data = {}, seq = 0;       // my state
      var others = {};                          // peer key → {n, v} latest broadcast data
      var presSent = [], presDirty = false, presTimer = null, presBusy = false;
      var bcDirty = false, bcTimer = null, bcLast = 0, connected = false;
      var greetTimer = null;

      function peers() {
        if (!ch) return [];
        var ps = ch.presenceState(), out = [], seenMe = false;
        Object.keys(ps).forEach(function (k) {
          var metas = ps[k]; var m = metas[metas.length - 1] || {}; var p = {};
          if (k === myId) { seenMe = true; Object.assign(p, pres, data); }
          else {
            PRES_KEYS.forEach(function (f) { if (f in m) p[f] = m[f]; });
            var d = others[k] && others[k].v;
            if (d && typeof d === 'object') Object.keys(d).forEach(function (f) { if (PRES_KEYS.indexOf(f) < 0) p[f] = d[f]; });
          }
          out.push({ peer: k, presence: p, isMe: k === myId, sameTab: k === myId, kind: 'human' });
        });
        if (!seenMe && connected && pres.nick) out.push({ peer: myId, presence: Object.assign({}, pres, data), isMe: true, sameTab: true, kind: 'human' });
        return out;
      }
      var emitQueued = false;
      function emit() {
        if (emitQueued) return; emitQueued = true;
        setTimeout(function () {
          emitQueued = false; var p = peers();
          listeners.slice().forEach(function (f) { try { f({ peers: p }); } catch (e) {} });
        }, 0);
      }

      /* Presence: budgeted, always sends the latest. */
      function presSchedule() {
        if (presTimer || presBusy || !presDirty || !connected) return;
        var now = Date.now();
        presSent = presSent.filter(function (t) { return now - t < PRES_WINDOW; });
        var wait = presSent.length < PRES_MAX ? 0 : PRES_WINDOW - (now - presSent[0]) + 50;
        presTimer = setTimeout(presFlush, Math.max(wait, 40));
      }
      async function presFlush() {
        presTimer = null;
        if (left || !connected || !presDirty) return;
        presDirty = false; presBusy = true; presSent.push(Date.now());
        var res; try { res = await ch.track(clone(pres)); } catch (e) { res = 'error'; }
        presBusy = false; dbg('track', res);
        if (res !== 'ok') presDirty = true;
        presSchedule();
      }

      /* Broadcast: coalesced, rate-limited. */
      function bcSchedule() {
        if (bcTimer || !bcDirty || !connected) return;
        bcTimer = setTimeout(bcFlush, Math.max(15, BC_GAP - (Date.now() - bcLast)));
      }
      function bcFlush() {
        bcTimer = null;
        if (left || !connected || !bcDirty) return;
        bcDirty = false; bcLast = Date.now(); seq++;
        ch.send({ type: 'broadcast', event: 'st', payload: { k: myId, n: seq, v: clone(data) } })
          .then(function (r) { if (r !== 'ok') { dbg('send', r); bcDirty = true; bcSchedule(); } })
          .catch(function () { bcDirty = true; bcSchedule(); });
      }
      function hasData() { return Object.keys(data).some(function (k) { return meaningful(data[k]); }); }

      function connect() {
        return new Promise(function (resolve, reject) {
          var c = sb.channel(topic, { config: { presence: { key: myId }, broadcast: { self: false, ack: false } } });
          ch = c;
          c.on('presence', { event: 'sync' }, function () {
            if (c !== ch) return;
            var keys = c.presenceState();
            Object.keys(others).forEach(function (k) { if (!(k in keys)) delete others[k]; });
            emit();
          });
          c.on('presence', { event: 'join' }, function (ev) {
            if (c !== ch || ev.key === myId) return;
            // someone new arrived: tell them our game state (spread out to avoid bursts)
            if (hasData() && !greetTimer) greetTimer = setTimeout(function () { greetTimer = null; bcDirty = true; bcSchedule(); }, 150 + Math.random() * 900);
          });
          c.on('broadcast', { event: 'st' }, function (msg) {
            if (c !== ch) return;
            var p = msg && msg.payload; if (!p || typeof p.k !== 'string' || p.k === myId) return;
            var cur = others[p.k];
            if (cur && +p.n <= cur.n && +p.n > 1) return;
            others[p.k] = { n: +p.n || 0, v: p.v };
            emit();
          });
          var t = setTimeout(function () { if (!connected) reject(new Error('timeout')); }, 12000);
          c.subscribe(function (status, err) {
            if (c !== ch) return;
            dbg('status', status, err && err.message);
            if (status === 'SUBSCRIBED') {
              clearTimeout(t); connected = true; everJoined = true;
              presDirty = true; presSent = presSent.filter(function (x) { return Date.now() - x < PRES_WINDOW; });
              presSchedule();
              if (hasData()) { bcDirty = true; bcSchedule(); }
              resolve();
            } else if (status === 'CHANNEL_ERROR' || status === 'TIMED_OUT' || status === 'CLOSED') {
              var was = connected; connected = false;
              if (!everJoined) { clearTimeout(t); reject(err || new Error(status)); return; }
              if (left) return;
              if (was) reconnect();
            }
          });
        });
      }
      var reconnecting = false;
      function reconnect() {
        if (reconnecting || left) return; reconnecting = true;
        var old = ch; ch = null; try { sb.removeChannel(old); } catch (e) {}
        var tries = 0;
        (function again() {
          if (left) return;
          tries++;
          setTimeout(function () {
            connect().then(function () { reconnecting = false; emit(); })
              .catch(function () {
                try { sb.removeChannel(ch); } catch (e) {} ch = null;
                if (tries >= 6) { reconnecting = false; errHandlers.forEach(function (f) { try { f(new Error('lost')); } catch (e) {} }); }
                else again();
              });
          }, 800 * tries);
        })();
      }

      await connect();

      return {
        presence: function (patch) {
          var pChanged = false, dChanged = false;
          Object.keys(patch || {}).forEach(function (k) {
            var v = patch[k];
            if (PRES_KEYS.indexOf(k) >= 0) { if (JSON.stringify(pres[k]) !== JSON.stringify(v)) { pres[k] = v; pChanged = true; } }
            else { data[k] = v; dChanged = true; }
          });
          if (pChanged) { presDirty = true; presSchedule(); }
          if (dChanged) { bcDirty = true; bcSchedule(); }
          if (pChanged || dChanged) emit();
          return Promise.resolve();
        },
        onPeers: function (cb, eb) {
          listeners.push(cb); if (eb) errHandlers.push(eb);
          setTimeout(function () { try { cb({ peers: peers() }); } catch (e) {} }, 0);
          return function () {
            listeners = listeners.filter(function (f) { return f !== cb; });
            errHandlers = errHandlers.filter(function (f) { return f !== eb; });
          };
        },
        leave: function () {
          left = true; clearTimeout(presTimer); clearTimeout(bcTimer); clearTimeout(greetTimer);
          try { ch && ch.untrack(); } catch (e) {}
          try { ch && sb.removeChannel(ch); } catch (e) {}
        }
      };
    }
    return { join: join };
  })();
})();
