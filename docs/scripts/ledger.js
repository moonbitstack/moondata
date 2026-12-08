(() => {
  const THEME_KEY = "moondata_theme_mode";
  const TZ_KEY = "moondata_tz";
  const LANG_KEY = "moondata_lang";
  const root = document.documentElement;
  const params = new URLSearchParams(window.location.search);

  const pickLogo = (param) => {
    const v = String(param || "").toLowerCase();
    if (v === "e" || v === "matrix") return "matrix";
    if (v === "a" || v === "fold") return "default";
    return Math.random() < 0.05 ? "matrix" : "default";
  };

  const logoVariant = pickLogo(params.get("logo"));
  root.dataset.logo = logoVariant;
  if (logoVariant === "matrix") {
    const icon = document.querySelector('link[rel="icon"]');
    if (icon) icon.setAttribute("href", "./assets/logo-matrix.svg");
  }

  const markScroll = () => root.classList.toggle("at-top", window.scrollY === 0);
  window.addEventListener("scroll", markScroll, { passive: true });
  markScroll();

  const detectLang = () => {
    const saved = sessionStorage.getItem(LANG_KEY);
    if (saved === "zh" || saved === "en") return saved;
    const primary = String((navigator.languages && navigator.languages[0]) || navigator.language || "").toLowerCase();
    if (primary.startsWith("zh")) return "zh";
    if (primary.startsWith("en")) return "en";
    return "en";
  };

  const defaultTz = () => {
    try {
      return Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
    } catch (_) {
      return "UTC";
    }
  };

  const hourInTz = (tz) => {
    try {
      const parts = new Intl.DateTimeFormat("en-GB", { hour: "numeric", hour12: false, timeZone: tz }).formatToParts(new Date());
      const h = parts.find((p) => p.type === "hour");
      return h ? Number(h.value) % 24 : new Date().getHours();
    } catch (_) {
      return new Date().getHours();
    }
  };

  const resolveTheme = (mode, tz) => {
    if (mode === "light" || mode === "dark") return mode;
    if (mode === "scheduled") {
      const h = hourInTz(tz);
      return h >= 7 && h < 19 ? "light" : "dark";
    }
    return window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
  };

  const LABELS = {
    en: { system: "Auto", light: "Cotton", dark: "Obsidian", scheduled: "Timed" },
    zh: { system: "随系统", light: "棉纸", dark: "曜黑", scheduled: "按时" },
  };

  const applyTheme = (mode, persist) => {
    const tz = sessionStorage.getItem(TZ_KEY) || defaultTz();
    if (persist) sessionStorage.setItem(THEME_KEY, mode);
    const resolved = resolveTheme(mode, tz);
    root.dataset.themeMode = mode;
    root.dataset.resolvedTheme = resolved;
    document.querySelectorAll("[data-theme-opt]").forEach((b) => {
      b.setAttribute("aria-pressed", String(b.dataset.themeOpt === mode));
    });
    const label = document.getElementById("theme-label");
    if (label) label.textContent = (LABELS[root.dataset.lang === "zh" ? "zh" : "en"] || LABELS.en)[mode] || "Auto";
    // The mark is struck twice, once on cotton and once on obsidian: pick the one that belongs
    // to the stock the reader is actually on, so a manual override does not leave the wrong ink.
    const markPrefix = logoVariant === "matrix" ? "logo-matrix" : "logo";
    document.querySelectorAll("img.brand-mark").forEach((img) => {
      const next = `./assets/${markPrefix}-${resolved}.svg`;
      if (img.getAttribute("src") !== next) img.setAttribute("src", next);
    });
  };

  const applyLang = (lang, persist) => {
    if (persist) sessionStorage.setItem(LANG_KEY, lang);
    root.dataset.lang = lang;
    root.lang = lang === "zh" ? "zh-CN" : "en";
    document.querySelectorAll("[data-en][data-zh]").forEach((el) => {
      // The authored markup is the English edition; keep it once, so switching back restores
      // the inline code rather than flattening the paragraph to plain text.
      if (!el.hasAttribute("data-en-html")) el.setAttribute("data-en-html", el.innerHTML);
      el.innerHTML = lang === "zh" ? el.dataset.zh : el.getAttribute("data-en-html");
    });
    document.querySelectorAll("[data-placeholder-en][data-placeholder-zh]").forEach((el) => {
      el.setAttribute("placeholder", lang === "zh" ? el.dataset.placeholderZh : el.dataset.placeholderEn);
    });
    const btn = document.getElementById("lang-toggle");
    if (btn) btn.textContent = lang === "zh" ? "EN" : "中文";
    applyTheme(root.dataset.themeMode || "system", false);
    document.dispatchEvent(new CustomEvent("moondata:lang", { detail: { lang } }));
  };

  const initMode = params.get("theme") || sessionStorage.getItem(THEME_KEY) || "system";
  const initLang = params.get("lang") || detectLang();
  root.dataset.themeMode = initMode;
  root.dataset.resolvedTheme = resolveTheme(initMode, sessionStorage.getItem(TZ_KEY) || defaultTz());
  root.dataset.lang = initLang;
  root.lang = initLang === "zh" ? "zh-CN" : "en";

  document.addEventListener("DOMContentLoaded", () => {
    const tz = document.getElementById("tz");
    if (tz) {
      const current = sessionStorage.getItem(TZ_KEY) || defaultTz();
      const zones = [current, "UTC", "Asia/Shanghai", "Asia/Tokyo", "Europe/London", "America/New_York"].filter(
        (v, i, a) => v && a.indexOf(v) === i,
      );
      tz.innerHTML = zones.map((z) => `<option value="${z}">${z}</option>`).join("");
      tz.value = current;
      tz.addEventListener("change", () => {
        sessionStorage.setItem(TZ_KEY, tz.value);
        applyTheme(root.dataset.themeMode || "system", false);
      });
    }

    const trigger = document.getElementById("theme-trigger");
    const drawer = document.getElementById("drawer");
    if (trigger && drawer) {
      trigger.addEventListener("click", (event) => {
        event.stopPropagation();
        const open = drawer.classList.toggle("is-open");
        trigger.setAttribute("aria-expanded", String(open));
      });
      document.addEventListener("click", (event) => {
        if (!drawer.contains(event.target) && event.target !== trigger) {
          drawer.classList.remove("is-open");
          trigger.setAttribute("aria-expanded", "false");
        }
      });
      document.addEventListener("keydown", (event) => {
        if (event.key === "Escape" && drawer.classList.contains("is-open")) {
          drawer.classList.remove("is-open");
          trigger.setAttribute("aria-expanded", "false");
          trigger.focus();
        }
      });
    }

    document.querySelectorAll("[data-theme-opt]").forEach((b) => {
      b.addEventListener("click", () => applyTheme(b.dataset.themeOpt, true));
    });

    const langBtn = document.getElementById("lang-toggle");
    if (langBtn) {
      langBtn.addEventListener("click", () => applyLang(root.dataset.lang === "zh" ? "en" : "zh", true));
    }

    if (window.matchMedia) {
      window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => {
        if ((root.dataset.themeMode || "system") === "system") applyTheme("system", false);
      });
    }

    document.querySelectorAll("[data-copy]").forEach((b) => {
      b.addEventListener("click", async () => {
        const el = document.querySelector(b.dataset.copy);
        if (!el) return;
        try {
          await navigator.clipboard.writeText(el.textContent.trim());
          const old = b.textContent;
          b.textContent = root.dataset.lang === "zh" ? "已复制" : "Copied";
          setTimeout(() => {
            b.textContent = old;
          }, 1200);
        } catch (_) {}
      });
    });

    applyLang(initLang, false);
    applyTheme(initMode, false);

    const search = document.getElementById("reg-search");
    if (search) {
      search.addEventListener("input", () => {
        const q = search.value.trim().toLowerCase();
        let shown = 0;
        document.querySelectorAll(".subschedule[data-pkg]").forEach((section) => {
          let visible = 0;
          section.querySelectorAll(".decl").forEach((row) => {
            const hit = !q || row.textContent.toLowerCase().includes(q);
            row.style.display = hit ? "" : "none";
            if (hit) visible += 1;
          });
          section.style.display = visible > 0 ? "" : "none";
          shown += visible;
        });
        const out = document.getElementById("reg-shown");
        if (out) out.textContent = String(shown);
      });
    }
  });

  document.addEventListener("dragstart", (event) => {
    if (!(event.target && event.target.closest && event.target.closest("[draggable='true']"))) {
      event.preventDefault();
    }
  });

  document.addEventListener("keydown", (event) => {
    if ((event.ctrlKey || event.metaKey) && !event.altKey && !event.shiftKey && String(event.key).toLowerCase() === "a") {
      const t = event.target;
      if (t && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.isContentEditable)) return;
      const sel = window.getSelection && window.getSelection();
      const anchor = sel && sel.anchorNode ? (sel.anchorNode.nodeType === 1 ? sel.anchorNode : sel.anchorNode.parentElement) : null;
      const pre = anchor && anchor.closest ? anchor.closest("pre") : null;
      if (pre && sel && !sel.isCollapsed) {
        event.preventDefault();
        const range = document.createRange();
        range.selectNodeContents(pre);
        sel.removeAllRanges();
        sel.addRange(range);
        return;
      }
      event.preventDefault();
    }
  });
})();
