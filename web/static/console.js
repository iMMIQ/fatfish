/* fatfish Console — Client UX, HTMX Integration, Command Palette & Live Log Viewer */
(() => {
  'use strict';

  const THEME_KEY = 'fatfish_theme';
  const POLL_KEY = 'fatfish_dash_poll';

  /* ==================== Theme ==================== */
  function getTheme() {
    return document.documentElement.getAttribute('data-theme') || 'dark';
  }
  function applyTheme(t) {
    document.documentElement.setAttribute('data-theme', t);
    try { localStorage.setItem(THEME_KEY, t); } catch (_) {}
    document.querySelectorAll('[data-theme-label]').forEach((el) => {
      el.textContent = t === 'dark' ? 'Light' : 'Dark';
    });
  }
  function toggleTheme() {
    const next = getTheme() === 'dark' ? 'light' : 'dark';
    applyTheme(next);
    showToast(`Switched to ${next} theme`, 'info', 2000);
  }
  window.fatfishToggleTheme = toggleTheme;

  /* ==================== Toasts ==================== */
  function ensureToastStack() {
    let stack = document.getElementById('toast-stack');
    if (!stack) {
      stack = document.createElement('div');
      stack.id = 'toast-stack';
      stack.className = 'toast-stack';
      stack.setAttribute('aria-live', 'polite');
      document.body.appendChild(stack);
    }
    return stack;
  }
  function showToast(message, level = 'info', duration = 4200) {
    if (!message) return;
    const stack = ensureToastStack();
    const el = document.createElement('div');
    el.className = `toast ${level}`;
    el.textContent = message;
    el.title = 'Click to dismiss';
    const dismiss = () => {
      el.style.opacity = '0';
      el.style.transform = 'translateY(6px)';
      el.style.transition = 'opacity 0.16s ease, transform 0.16s ease';
      setTimeout(() => el.remove(), 170);
    };
    el.addEventListener('click', dismiss);
    stack.appendChild(el);
    while (stack.children.length > 5) stack.firstElementChild.remove();
    if (duration > 0) setTimeout(dismiss, duration);
  }
  window.showToast = showToast;

  /* ==================== HTMX Global Hooks ==================== */
  let activeReqs = 0;
  function barStart() {
    const bar = document.getElementById('htmx-bar');
    if (!bar) return;
    activeReqs++;
    bar.classList.remove('done');
    bar.classList.add('active');
  }
  function barEnd() {
    const bar = document.getElementById('htmx-bar');
    if (!bar) return;
    activeReqs = Math.max(0, activeReqs - 1);
    if (activeReqs === 0) {
      bar.classList.remove('active');
      bar.classList.add('done');
      setTimeout(() => bar.classList.remove('done'), 260);
    }
  }

  document.addEventListener('htmx:beforeRequest', barStart);
  document.addEventListener('htmx:afterRequest', (evt) => {
    barEnd();
    const xhr = evt.detail && evt.detail.xhr;
    if (xhr && xhr.status === 401) {
      showToast('Session expired — redirecting to sign in', 'warn', 2500);
      setTimeout(() => { window.location.href = '/login'; }, 600);
    }
  });
  document.addEventListener('htmx:sendError', () => {
    barEnd();
    showToast('Network error — could not reach console server', 'err');
  });
  // HTMX 2.0 skips swapping 4xx/5xx by default; allow swapping error badge HTML cleanly,
  // but never run delete/none swaps on failure (keep failed items in DOM and show a fallback toast).
  document.addEventListener('htmx:beforeSwap', (evt) => {
    const d = evt.detail;
    const xhr = d && d.xhr;
    if (!xhr || xhr.status < 400 || xhr.status === 401) return;
    const triggerElt = (d.requestConfig && d.requestConfig.elt) || d.elt;
    const swapSpec = (
      d.swapOverride ||
      (triggerElt && triggerElt.getAttribute && triggerElt.getAttribute('hx-swap')) ||
      (d.elt && d.elt.getAttribute && d.elt.getAttribute('hx-swap')) ||
      ''
    ).trim().toLowerCase();
    if (swapSpec.startsWith('delete') || swapSpec.startsWith('none')) {
      d.shouldSwap = false;
      const trig = xhr.getResponseHeader && (
        xhr.getResponseHeader('HX-Trigger') ||
        xhr.getResponseHeader('HX-Trigger-After-Settle') ||
        xhr.getResponseHeader('HX-Trigger-After-Swap')
      );
      if (!trig) {
        const plain = (xhr.responseText || '').replace(/<[^>]*>/g, '').trim();
        showToast(plain || `Request failed (HTTP ${xhr.status})`, 'err');
      }
      return;
    }
    if (xhr.responseText) {
      d.shouldSwap = true;
      d.isError = false;
    }
  });
  document.addEventListener('consoleToast', (evt) => {
    const d = evt.detail || {};
    showToast(d.message || d.value || '', d.level || 'ok');
  });
  document.addEventListener('refreshPage', (evt) => {
    const delay = (evt.detail && evt.detail.delay) || 650;
    setTimeout(() => window.location.reload(), delay);
  });

  /* ==================== Mobile Sidebar ==================== */
  function initSidebar() {
    const sidebar = document.getElementById('sidebar');
    const backdrop = document.getElementById('sidebar-backdrop');
    const toggle = document.getElementById('menu-toggle');
    if (!sidebar || !backdrop || !toggle) return;
    const setOpen = (open) => {
      sidebar.classList.toggle('open', open);
      backdrop.classList.toggle('open', open);
    };
    toggle.addEventListener('click', () => setOpen(!sidebar.classList.contains('open')));
    backdrop.addEventListener('click', () => setOpen(false));
    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape') setOpen(false);
    });
  }

  /* ==================== Command Palette (Cmd/Ctrl + K) ==================== */
  const COMMANDS = [
    { label: 'Dashboard', desc: 'Runtime telemetry, breakers & KV cache', url: '/' },
    { label: 'Live Logs', desc: 'Real-time SSE structured log stream', url: '/logs' },
    { label: 'Usage & Billing', desc: 'API tokens, estimated cost, Zhipu quota, Maps caps & BigQuery bills', url: '/usage' },
    { label: 'Memory Explorer', desc: 'Pinned notes, L1 episodes, L2 profiles & lore', url: '/memory' },
    { label: 'Stickers', desc: 'Dual-vector search lab & review queue', url: '/stickers' },
    { label: 'Config & Policy', desc: 'Persona markdown & live YAML/expr editor', url: '/config' },
    { label: 'Travel', desc: 'Footprint map, boarding pass & micro-journal', url: '/travel' },
    { label: 'Trading', desc: 'Portfolio NAV, quant lab & autonomous ledger', url: '/trading' },
    { label: 'Toggle Theme (Dark / Light)', desc: 'Switch console color theme', action: toggleTheme },
    { label: 'Reload Current Page', desc: 'Fetch fresh server state', action: () => window.location.reload() },
  ];

  function initCommandPalette() {
    const backdrop = document.getElementById('cmdk-backdrop');
    const input = document.getElementById('cmdk-input');
    const list = document.getElementById('cmdk-list');
    if (!backdrop || !input || !list) return;

    let filtered = COMMANDS.slice();
    let sel = 0;

    function render() {
      list.innerHTML = '';
      if (!filtered.length) {
        const empty = document.createElement('div');
        empty.className = 'empty-state';
        empty.textContent = 'No matching commands';
        list.appendChild(empty);
        return;
      }
      filtered.forEach((cmd, idx) => {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'cmdk-item' + (idx === sel ? ' selected' : '');
        const left = document.createElement('span');
        left.textContent = cmd.label;
        const right = document.createElement('small');
        right.textContent = cmd.desc;
        btn.append(left, right);
        btn.addEventListener('click', () => run(cmd));
        btn.addEventListener('mouseenter', () => { sel = idx; updateSel(); });
        list.appendChild(btn);
      });
    }
    function updateSel() {
      Array.from(list.children).forEach((el, idx) => el.classList.toggle('selected', idx === sel));
    }
    function run(cmd) {
      close();
      if (cmd.url) window.location.href = cmd.url;
      else if (cmd.action) cmd.action();
    }
    function open() {
      backdrop.classList.add('open');
      input.value = '';
      filtered = COMMANDS.slice();
      sel = 0;
      render();
      setTimeout(() => input.focus(), 10);
    }
    function close() {
      backdrop.classList.remove('open');
    }

    document.querySelectorAll('[data-open-cmdk]').forEach((el) => el.addEventListener('click', open));
    backdrop.addEventListener('click', (e) => { if (e.target === backdrop) close(); });
    input.addEventListener('input', () => {
      const q = input.value.trim().toLowerCase();
      filtered = !q ? COMMANDS.slice() : COMMANDS.filter((c) =>
        c.label.toLowerCase().includes(q) || c.desc.toLowerCase().includes(q)
      );
      sel = 0;
      render();
    });
    input.addEventListener('keydown', (e) => {
      if (e.key === 'ArrowDown') { e.preventDefault(); sel = (sel + 1) % Math.max(filtered.length, 1); updateSel(); }
      else if (e.key === 'ArrowUp') { e.preventDefault(); sel = (sel - 1 + Math.max(filtered.length, 1)) % Math.max(filtered.length, 1); updateSel(); }
      else if (e.key === 'Enter' && filtered[sel]) { e.preventDefault(); run(filtered[sel]); }
      else if (e.key === 'Escape') { e.preventDefault(); close(); }
    });
    document.addEventListener('keydown', (e) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        if (backdrop.classList.contains('open')) close();
        else open();
      }
    });
  }

  /* ==================== Image Lightbox ==================== */
  function initLightbox() {
    const lb = document.getElementById('lightbox');
    const lbImg = document.getElementById('lightbox-img');
    const lbCap = document.getElementById('lightbox-cap');
    const lbOpen = document.getElementById('lightbox-open');
    if (!lb || !lbImg) return;

    const close = () => lb.classList.remove('open');
    lb.addEventListener('click', (e) => {
      if (e.target === lb || e.target === lbImg) close();
    });
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape') close(); });

    document.addEventListener('click', (e) => {
      const img = e.target.closest('img.img-card, img[data-lightbox]');
      if (!img) return;
      lbImg.src = img.src;
      if (lbCap) lbCap.textContent = img.alt || 'Image preview';
      if (lbOpen) lbOpen.href = img.src;
      lb.classList.add('open');
    });
  }

  /* ==================== Tabs ==================== */
  function initTabs() {
    document.querySelectorAll('[data-tab-group]').forEach((group) => {
      const name = group.getAttribute('data-tab-group');
      const btns = Array.from(group.querySelectorAll('.tab-btn[data-tab]'));
      const panels = Array.from(document.querySelectorAll(`.tab-panel[data-tab-for="${name}"]`));
      if (!btns.length || !panels.length) return;

      const activate = (id, save) => {
        btns.forEach((b) => b.classList.toggle('active', b.getAttribute('data-tab') === id));
        panels.forEach((p) => p.classList.toggle('active', p.getAttribute('data-tab-panel') === id));
        if (save) {
          try { sessionStorage.setItem('fatfish_tab_' + name, id); } catch (_) {}
        }
      };

      let initial = btns[0].getAttribute('data-tab');
      try {
        const saved = sessionStorage.getItem('fatfish_tab_' + name);
        if (saved && btns.some((b) => b.getAttribute('data-tab') === saved)) initial = saved;
      } catch (_) {}
      activate(initial, false);

      btns.forEach((b) => b.addEventListener('click', () => activate(b.getAttribute('data-tab'), true)));
    });
  }

  /* ==================== Client-Side Instant Filter ==================== */
  function initFilters() {
    document.querySelectorAll('input[data-filter-scope]').forEach((input) => {
      const scopeSel = input.getAttribute('data-filter-scope');
      const countEl = document.querySelector(input.getAttribute('data-filter-count') || '');
      const run = () => {
        const q = input.value.trim().toLowerCase();
        const scope = document.querySelector(scopeSel);
        if (!scope) return;
        const items = scope.querySelectorAll('[data-filter-item]');
        let shown = 0;
        items.forEach((el) => {
          const hay = (el.getAttribute('data-filter-text') || el.textContent || '').toLowerCase();
          const match = !q || hay.includes(q);
          el.style.display = match ? '' : 'none';
          if (match) shown++;
        });
        if (countEl) countEl.textContent = q ? `${shown} / ${items.length}` : `${items.length}`;
      };
      input.addEventListener('input', run);
    });
  }

  /* ==================== Copy Buttons ==================== */
  function initCopyButtons() {
    document.addEventListener('click', async (e) => {
      const btn = e.target.closest('[data-copy], [data-copy-target]');
      if (!btn) return;
      let text = btn.getAttribute('data-copy') || '';
      const targetSel = btn.getAttribute('data-copy-target');
      if (targetSel) {
        const target = document.querySelector(targetSel);
        if (target) text = target.textContent || target.value || '';
      }
      if (!text) return;
      try {
        await navigator.clipboard.writeText(text);
        showToast('Copied to clipboard', 'ok', 2000);
      } catch (_) {
        const ta = document.createElement('textarea');
        ta.value = text;
        document.body.appendChild(ta);
        ta.select();
        document.execCommand('copy');
        ta.remove();
        showToast('Copied to clipboard', 'ok', 2000);
      }
    });
  }

  /* ==================== Code Editors (Config & Persona) ==================== */
  function initEditors() {
    document.querySelectorAll('textarea[data-code-editor]').forEach((ta) => {
      let initial = ta.value;
      const form = ta.closest('form');
      const metaEl = form && form.querySelector('[data-editor-meta]');
      const dirtyEl = form && form.querySelector('[data-dirty-badge]');

      const updateMeta = () => {
        const lines = ta.value ? ta.value.split('\n').length : 0;
        if (metaEl) metaEl.textContent = `${lines} lines · ${ta.value.length} chars`;
        if (dirtyEl) dirtyEl.style.display = ta.value !== initial ? 'inline-flex' : 'none';
      };
      updateMeta();
      ta.addEventListener('input', updateMeta);
      ta.addEventListener('keydown', (e) => {
        if (e.key === 'Tab') {
          e.preventDefault();
          const start = ta.selectionStart;
          const end = ta.selectionEnd;
          ta.value = ta.value.slice(0, start) + '  ' + ta.value.slice(end);
          ta.selectionStart = ta.selectionEnd = start + 2;
          updateMeta();
        } else if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 's') {
          e.preventDefault();
          if (form) form.requestSubmit();
        }
      });
      if (form) {
        form.addEventListener('htmx:afterRequest', (evt) => {
          if (!evt.detail || evt.detail.elt !== form) return;
          if (evt.detail.successful) {
            initial = ta.value;
            if (dirtyEl) dirtyEl.style.display = 'none';
          }
        });
      }
    });
  }

  /* ==================== Dashboard Live Polling ==================== */
  function initDashboardPoll() {
    const target = document.getElementById('dashboard-live');
    const ctrl = document.getElementById('dash-poll-ctrl');
    if (!target || !ctrl) return;

    let timer = null;
    let sec = 0;
    try { sec = parseInt(localStorage.getItem(POLL_KEY) || '0', 10) || 0; } catch (_) {}

    const buttons = Array.from(ctrl.querySelectorAll('button[data-poll]'));
    const setPoll = (nextSec) => {
      sec = nextSec;
      try { localStorage.setItem(POLL_KEY, String(sec)); } catch (_) {}
      buttons.forEach((b) => b.classList.toggle('active', parseInt(b.getAttribute('data-poll'), 10) === sec));
      if (timer) { clearInterval(timer); timer = null; }
      if (sec > 0 && window.htmx) {
        timer = setInterval(() => {
          if (document.visibilityState === 'visible') {
            window.htmx.ajax('GET', '/api/dashboard/partial', { target: '#dashboard-live', swap: 'innerHTML' });
          }
        }, sec * 1000);
      }
    };
    buttons.forEach((b) => b.addEventListener('click', () => setPoll(parseInt(b.getAttribute('data-poll'), 10))));
    const manual = document.getElementById('dash-refresh-now');
    if (manual && window.htmx) {
      manual.addEventListener('click', () => {
        window.htmx.ajax('GET', '/api/dashboard/partial', { target: '#dashboard-live', swap: 'innerHTML' });
      });
    }
    setPoll(sec);
  }

  /* ==================== Structured Live Logs (SSE) ==================== */
  function initLiveLogs() {
    const viewport = document.getElementById('log-viewport');
    const seedEl = document.getElementById('log-seed');
    if (!viewport || !seedEl) return;

    const searchInput = document.getElementById('log-search');
    const pauseBtn = document.getElementById('log-pause');
    const clearBtn = document.getElementById('log-clear');
    const followChk = document.getElementById('log-follow');
    const statusDot = document.getElementById('log-conn-dot');
    const statusText = document.getElementById('log-conn-text');
    const countBadge = document.getElementById('log-count');
    const levelBtns = Array.from(document.querySelectorAll('.level-pill[data-lvl]'));

    const MAX_ENTRIES = 800;
    let activeLevel = 'ALL';
    let paused = false;
    let pendingQueue = [];
    const entries = [];

    function parseLine(raw) {
      const text = (raw || '').trim();
      if (!text) return null;
      try {
        const obj = JSON.parse(text);
        const ts = obj.time ? formatTime(obj.time) : '';
        const lvl = String(obj.level || 'INFO').toUpperCase();
        const msg = obj.msg != null ? String(obj.msg) : '';
        const attrs = [];
        for (const [k, v] of Object.entries(obj)) {
          if (k === 'time' || k === 'level' || k === 'msg') continue;
          attrs.push([k, typeof v === 'object' ? JSON.stringify(v) : String(v)]);
        }
        return { raw: text, pretty: JSON.stringify(obj, null, 2), ts, lvl, msg, attrs, search: text.toLowerCase() };
      } catch (_) {
        return { raw: text, pretty: text, ts: '', lvl: 'INFO', msg: text, attrs: [], search: text.toLowerCase() };
      }
    }
    function formatTime(t) {
      const m = String(t).match(/T(\d{2}:\d{2}:\d{2})/);
      return m ? m[1] : String(t).slice(0, 19);
    }

    function matches(item) {
      if (activeLevel !== 'ALL' && item.lvl !== activeLevel) return false;
      const q = searchInput ? searchInput.value.trim().toLowerCase() : '';
      if (q && !item.search.includes(q)) return false;
      return true;
    }

    function buildRow(item) {
      const row = document.createElement('div');
      row.className = `log-entry lvl-${item.lvl}`;

      const tEl = document.createElement('span');
      tEl.className = 'log-time';
      tEl.textContent = item.ts || '--:--:--';

      const lEl = document.createElement('span');
      lEl.className = `log-lvl ${item.lvl}`;
      lEl.textContent = item.lvl;

      const bEl = document.createElement('div');
      bEl.className = 'log-body';

      const mEl = document.createElement('span');
      mEl.className = 'log-msg';
      mEl.textContent = item.msg;
      bEl.appendChild(mEl);

      item.attrs.forEach(([k, v]) => {
        const kv = document.createElement('span');
        kv.className = 'log-kv';
        const keyNode = document.createElement('b');
        keyNode.textContent = k + '=';
        kv.append(keyNode, document.createTextNode(v));
        bEl.appendChild(kv);
      });

      const rawBox = document.createElement('div');
      rawBox.className = 'log-raw';
      rawBox.textContent = item.pretty;

      row.append(tEl, lEl, bEl, rawBox);
      row.addEventListener('click', () => row.classList.toggle('expanded'));
      return row;
    }

    function updateCount() {
      if (countBadge) countBadge.textContent = `${viewport.children.length} / ${entries.length}`;
    }

    function rerenderAll() {
      const frag = document.createDocumentFragment();
      entries.forEach((it) => {
        if (matches(it)) {
          const row = buildRow(it);
          it.el = row;
          frag.appendChild(row);
        } else {
          it.el = null;
        }
      });
      viewport.innerHTML = '';
      viewport.appendChild(frag);
      updateCount();
      if (!followChk || followChk.checked) viewport.scrollTop = viewport.scrollHeight;
    }

    function appendLine(raw) {
      const item = parseLine(raw);
      if (!item) return;
      entries.push(item);
      if (entries.length > MAX_ENTRIES) {
        const evicted = entries.shift();
        if (evicted && evicted.el) {
          evicted.el.remove();
          evicted.el = null;
        }
      }
      if (matches(item)) {
        const row = buildRow(item);
        item.el = row;
        viewport.appendChild(row);
        if (!followChk || followChk.checked) viewport.scrollTop = viewport.scrollHeight;
      } else {
        item.el = null;
      }
      updateCount();
    }

    // Seed initial buffered logs
    const initialRaw = (typeof seedEl.value === 'string' ? seedEl.value : seedEl.textContent) || '';
    initialRaw.split('\n').forEach((line) => {
      const item = parseLine(line);
      if (item) entries.push(item);
    });
    rerenderAll();

    levelBtns.forEach((b) => b.addEventListener('click', () => {
      activeLevel = b.getAttribute('data-lvl');
      levelBtns.forEach((x) => x.classList.toggle('active', x === b));
      rerenderAll();
    }));
    if (searchInput) searchInput.addEventListener('input', rerenderAll);
    if (clearBtn) clearBtn.addEventListener('click', () => {
      entries.length = 0;
      pendingQueue = [];
      viewport.innerHTML = '';
      updateCount();
    });
    if (pauseBtn) pauseBtn.addEventListener('click', () => {
      paused = !paused;
      if (!paused && pendingQueue.length) {
        pendingQueue.forEach(appendLine);
        pendingQueue = [];
      }
      pauseBtn.textContent = paused ? 'Resume' : 'Pause';
    });

    let authChecking = false;
    const es = new EventSource('/api/logs/stream');
    es.onopen = () => {
      if (statusDot) { statusDot.className = 'dot ok dot-pulse'; }
      if (statusText) { statusText.textContent = 'Live'; }
    };
    es.onerror = () => {
      if (es.readyState === EventSource.CLOSED) {
        if (statusDot) { statusDot.className = 'dot err'; }
        if (statusText) { statusText.textContent = 'Disconnected (session expired)'; }
        if (!authChecking) {
          authChecking = true;
          fetch('/api/dashboard/partial', { credentials: 'same-origin' })
            .then((res) => {
              if (res.status === 401) {
                showToast('Session expired — redirecting to sign in', 'warn', 2500);
                setTimeout(() => { window.location.href = '/login'; }, 600);
              }
            })
            .catch(() => {})
            .finally(() => { authChecking = false; });
        }
        return;
      }
      if (statusDot) { statusDot.className = 'dot warn'; }
      if (statusText) { statusText.textContent = 'Reconnecting…'; }
    };
    es.onmessage = (e) => {
      if (paused) {
        pendingQueue.push(e.data);
        if (pendingQueue.length > MAX_ENTRIES) pendingQueue.shift();
        if (pauseBtn) pauseBtn.textContent = `Resume (${pendingQueue.length})`;
        return;
      }
      appendLine(e.data);
    };
    window.addEventListener('beforeunload', () => es.close());
  }

  /* ==================== Login Password Toggle ==================== */
  function initPasswordToggle() {
    document.querySelectorAll('[data-toggle-pass]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const input = document.getElementById(btn.getAttribute('data-toggle-pass'));
        if (!input) return;
        input.type = input.type === 'password' ? 'text' : 'password';
      });
    });
  }

  /* ==================== Boot ==================== */
  document.addEventListener('DOMContentLoaded', () => {
    applyTheme(getTheme());
    initSidebar();
    initCommandPalette();
    initLightbox();
    initTabs();
    initFilters();
    initCopyButtons();
    initEditors();
    initDashboardPoll();
    initLiveLogs();
    initPasswordToggle();
  });
})();
