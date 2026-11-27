/* Excited State: live rooms on Supabase Realtime.
   Implements the same small room API the game uses on claude.ai
   (join → presence / onPeers / leave), using Realtime Presence.
   No accounts and nothing stored: a room only exists while people are in it. */
(function () {
  var CFG = window.ES_SUPABASE || {};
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
      var ch = sb.channel('es:' + name, { config: { presence: { key: myId } } });
      var listeners = [], errHandlers = [], state = {}, joined = false, left = false;
      var dirty = false, sending = false, retry = 0, timer = null;

      function peers() {
        var ps = ch.presenceState(), out = [];
        Object.keys(ps).forEach(function (k) {
          var metas = ps[k]; var m = metas[metas.length - 1] || {}; var p = {};
          Object.keys(m).forEach(function (f) { if (f !== 'presence_ref') p[f] = m[f]; });
          out.push({ peer: k, presence: p, isMe: k === myId, sameTab: k === myId, kind: 'human' });
        });
        return out;
      }
      function emit() { var p = peers(); listeners.slice().forEach(function (f) { try { f({ peers: p }); } catch (e) {} }); }
      ch.on('presence', { event: 'sync' }, emit);

      // Send the latest state; coalesce bursts and retry if the server pushes back.
      function schedule(ms) { if (!timer) timer = setTimeout(flush, ms); }
      async function flush() {
        timer = null;
        if (left || !joined || sending || !dirty) return;
        sending = true; dirty = false;
        var res;
        try { res = await ch.track(JSON.parse(JSON.stringify(state))); } catch (e) { res = 'error'; }
        sending = false;
        if (res !== 'ok') { dirty = true; retry = Math.min(retry + 1, 6); schedule(250 * retry + Math.random() * 400); }
        else { retry = 0; if (dirty) schedule(60); }
      }

      await new Promise(function (resolve, reject) {
        var t = setTimeout(function () { reject(new Error('timeout')); }, 12000);
        ch.subscribe(function (status, err) {
          if (status === 'SUBSCRIBED') {
            clearTimeout(t);
            if (!joined) { joined = true; resolve(); } else { dirty = true; schedule(50); } // re-track after a reconnect
          } else if (status === 'CHANNEL_ERROR' || status === 'TIMED_OUT' || status === 'CLOSED') {
            if (!joined) { clearTimeout(t); reject(err || new Error(status)); }
            else if (!left) errHandlers.forEach(function (f) { try { f(err || new Error(status)); } catch (e) {} });
          }
        });
      });

      return {
        presence: function (patch) {
          Object.assign(state, patch || {}); dirty = true; schedule(30 + Math.random() * 40);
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
          left = true; clearTimeout(timer);
          try { ch.untrack(); } catch (e) {}
          try { sb.removeChannel(ch); } catch (e) {}
        }
      };
    }
    return { join: join };
  })();
})();
