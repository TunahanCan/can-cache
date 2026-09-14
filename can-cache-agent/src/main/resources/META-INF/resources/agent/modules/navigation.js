import { $, text } from "./components.js";

export function createNavigation({ state, views, onChange }) {
    const mobileMenu = matchMedia("(max-width: 760px)");
    const sidebar = $("sidebar"), shell = document.querySelector(".app-shell");
    function syncMenu() {
        const open = mobileMenu.matches && sidebar.classList.contains("open");
        sidebar.inert = mobileMenu.matches && !open;
        shell.inert = open;
        document.body.classList.toggle("menu-open", open);
    }
    function closeMenu() {
        const returnFocus = mobileMenu.matches && sidebar.contains(document.activeElement);
        sidebar.classList.remove("open"); $("sidebar-backdrop").hidden = true;
        $("menu-button").setAttribute("aria-expanded", "false");
        syncMenu();
        if (returnFocus) $("menu-button").focus();
    }
    function setView() {
        const hash = location.hash.slice(1);
        state.view = Object.hasOwn(views, hash) ? hash : "overview";
        const view = views[state.view];
        text("breadcrumb-current", view.label); text("page-description", view.description);
        text("page-title", view.title);
        document.title = `${view.label} · Can Cache`;
        document.body.dataset.view = state.view;
        document.querySelectorAll(".view-section").forEach(section => {
            section.hidden = !section.dataset.views.split(" ").includes(state.view);
        });
        document.querySelectorAll(".nav-link").forEach(link => {
            const active = link.dataset.view === state.view;
            link.classList.toggle("active", active);
            if (active) link.setAttribute("aria-current", "page"); else link.removeAttribute("aria-current");
        });
        document.querySelectorAll(".overview-only").forEach(link => { link.hidden = state.view !== "overview"; });
        document.querySelector(".activity-grid").classList.toggle("single-view", state.view !== "overview");
        $("event-filters").hidden = state.view !== "events";
        closeMenu(); onChange();
    }
    $("menu-button").addEventListener("click", () => {
        sidebar.classList.add("open"); $("sidebar-backdrop").hidden = false;
        $("menu-button").setAttribute("aria-expanded", "true");
        syncMenu(); document.querySelector(".nav-link.active").focus();
    });
    $("sidebar-close").addEventListener("click", closeMenu);
    $("sidebar-backdrop").addEventListener("click", closeMenu);
    mobileMenu.addEventListener("change", closeMenu);
    $("main-content").tabIndex = -1;
    document.querySelector(".skip-link").addEventListener("click", event => {
        event.preventDefault(); closeMenu(); $("main-content").focus();
    });
    document.querySelectorAll(".nav-link, .brand").forEach(link => link.addEventListener("click", closeMenu));
    document.addEventListener("keydown", event => {
        if (event.key === "Escape") closeMenu();
        if (event.key === "Tab" && mobileMenu.matches && sidebar.classList.contains("open")) {
            const focusable = [...sidebar.querySelectorAll('a[href], button:not([disabled])')].filter(item => item.getClientRects().length);
            const first = focusable[0], last = focusable.at(-1);
            if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last.focus(); }
            else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first.focus(); }
        }
        if (event.key === "/" && !event.ctrlKey && !event.metaKey && !event.altKey && !$("instance-dialog").open && !event.target.closest("input,textarea,[contenteditable]")) {
            event.preventDefault();
            if (!["overview", "instances"].includes(state.view)) { location.hash = "instances"; setView(); }
            closeMenu(); $("node-search").focus();
        }
    });
    window.addEventListener("hashchange", setView);
    return { start: setView };
}
