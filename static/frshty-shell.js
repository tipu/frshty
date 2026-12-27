/* frshty v2 shell — Linear-ish rail + main layout.
 *
 * Each page wraps its body content in <frshty-shell :features="...">…</frshty-shell>
 * which renders the dark sidebar nav on the left and slots the page content
 * into the main area. The shell also injects the .ln-root class on its root
 * div so the CSS variables in frshty-v2.css cascade correctly.
 *
 * Pages still own their own page-level chrome (topbar / breadcrumb / hero)
 * because each page's information density is different and the shell can't
 * generalise that.
 */
(function () {
	const SECTIONS = [
		{ title: 'Work', links: [
			{ href: '/tasks', label: 'Tasks', icon: '◈', match: ['/tasks', '/threads'] },
			{ href: '/tickets', label: 'Tickets', icon: '◑', pinnedBy: 'tickets' },
			{ href: '/reviews', label: 'Reviews', icon: '◐', pinnedBy: 'review_prs' },
			{ href: '/slack', label: 'Slack', icon: '◕', pinnedBy: 'slack' },
			{ href: '/vnc', label: 'Screens', icon: '▣' },
			{ href: '/timesheet', label: 'Timesheet', icon: '◒', feature: 'timesheet', pinnedBy: 'timesheet' },
			{ href: '/billing', label: 'Billing', icon: '◓', feature: 'billing', pinnedBy: 'billing' },
		]},
	];

	const MORE = [
		{ href: '/feed', label: 'Feed', icon: '◉', match: ['/feed', '/'] },
		{ href: '/global', label: 'Global', icon: '◎' },
		{ href: '/standup', label: 'Standup', icon: '☀' },
		{ href: '/autopilot', label: 'Autopilot', icon: '◆' },
		{ href: '/today', label: 'Today', icon: '☉' },
		{ href: '/wizard', label: 'Wizard', icon: '✦' },
		{ href: '/prd', label: 'PRD', icon: '▤' },
		{ href: '/scheduled', label: 'Scheduled', icon: '◔' },
		{ href: '/upwork', label: 'Upwork', icon: '◌', feature: 'upwork' },
		{ href: '/claude', label: 'Claude', icon: '◍' },
		{ href: '/config', label: 'Config', icon: '◌' },
	];

	function pathMatches(path, href) {
		if (href === '/') return path === '/';
		return path === href || path.indexOf(href + '/') === 0;
	}

	// A link can claim more than one path. Threads is a view of Tasks rather
	// than its own rail item, so /threads has to keep the Tasks item lit.
	function linkActive(path, link) {
		const hrefs = link.match || [link.href];
		return hrefs.some(h => pathMatches(path, h));
	}

	// Map URL paths back to the breadcrumb crumbs the topbar renders. Looking up
	// by current path keeps the topbar consistent across pages without each
	// page having to know its own breadcrumb. Each entry is [section, page] —
	// the rail's section header is reused as the breadcrumb root.
	const CRUMBS = {
		'/': ['Workspace', 'Feed'],
		'/feed': ['Workspace', 'Feed'],
		'/global': ['Workspace', 'Global'],
		'/standup': ['Work', 'Standup'],
		'/tasks': ['Work', 'Tasks'],
		'/threads': ['Work', 'Tasks', 'Threads'],
		'/autopilot': ['Work', 'Autopilot'],
		'/reviews': ['Work', 'Reviews'],
		'/today': ['Work', 'Today'],
		'/wizard': ['Work', 'Wizard'],
		'/tickets': ['Work', 'Tickets'],
		'/prd': ['Work', 'PRD'],
		'/scheduled': ['Work', 'Scheduled'],
		'/slack': ['Work', 'Slack'],
		'/upwork': ['Work', 'Upwork'],
		'/timesheet': ['Admin', 'Timesheet'],
		'/billing': ['Admin', 'Billing'],
		'/claude': ['Admin', 'Claude'],
		'/config': ['Admin', 'Config'],
	};

	function crumbsForPath(path) {
		if (CRUMBS[path]) return CRUMBS[path];
		// Detail routes — /tickets/DEV-475 → ["Work", "Tickets", "DEV-475"]
		const m = path.match(/^(\/tickets|\/reviews|\/prd|\/tasks|\/threads)\/(.+?)\/?$/);
		if (m && CRUMBS[m[1]]) return [...CRUMBS[m[1]], m[2]];
		return ['Workspace', 'Home'];
	}

	const FrshtyShell = {
		props: {
			features: { type: Object, default: () => ({}) },
			instance: { type: String, default: '' },
			userInitials: { type: String, default: '' },
			userName: { type: String, default: '' },
			counts: { type: Object, default: () => ({}) },
			// Pages can override the breadcrumb (e.g., ticket_detail wants
			// "Tickets / DEV-475" with a clickable Tickets link rather than
			// the auto-derived 3-segment crumb).
			crumbs: { type: Array, default: null },
			// "wide" → no max-width on .ln-page-wide, for table-dense pages.
			width: { type: String, default: 'normal' },
			// "bare" → the page content alone, for a page shown in a frame.
			bare: { type: Boolean, default: false },
		},
		data() {
			return { railOpen: false };
		},
		computed: {
			sections() {
				return SECTIONS.map(section => ({
					title: section.title,
					links: this.railLinks(section.links.filter(l => this.pinned(l))),
				}));
			},
			moreLinks() {
				const unpinned = SECTIONS.flatMap(s => s.links).filter(l => !this.pinned(l));
				return this.railLinks([...unpinned, ...MORE]);
			},
			moreActive() {
				return this.moreLinks.some(l => l.active);
			},
			breadcrumbs() {
				return this.crumbs || crumbsForPath(window.location.pathname);
			},
		},
		methods: {
			pinned(l) {
				return !l.pinnedBy || (this.features || {})[l.pinnedBy] === true;
			},
			railLinks(links) {
				const f = this.features || {};
				const path = window.location.pathname;
				return links
					.filter(l => !l.feature || f[l.feature] !== false)
					.map(l => Object.assign({}, l, {
						active: linkActive(path, l),
						count: this.counts[l.label.toLowerCase()] || 0,
					}));
			},
		},
		// The topbar is sticky. Every other sticky panel on the page has to
		// start below it, so publish the measured height as --ln-topbar-h and
		// keep it correct when the actions row wraps on a narrow window.
		//
		// A narrow window also shows the drawer button bar above the topbar,
		// and that bar is sticky too. Its height is published separately as
		// --ln-mobilebar-h, which is where the topbar sticks, and it is added
		// into --ln-topbar-h so every page panel keeps clearing both. The bar
		// is display:none above the breakpoint, so its height is 0 there and
		// the desktop value is unchanged.
		mounted() {
			this.$nextTick(() => {
				const bar = this.$el.querySelector('.ln-topbar');
				if (!bar) return;
				const mobilebar = this.$el.querySelector('.ln-mobilebar');
				const publish = () => {
					const mobileH = mobilebar ? Math.round(mobilebar.getBoundingClientRect().height) : 0;
					const h = Math.round(bar.getBoundingClientRect().height) + mobileH;
					document.documentElement.style.setProperty('--ln-mobilebar-h', mobileH + 'px');
					if (h > 0) document.documentElement.style.setProperty('--ln-topbar-h', h + 'px');
				};
				publish();
				if (window.ResizeObserver) {
					this._topbarObserver = new ResizeObserver(publish);
					this._topbarObserver.observe(bar);
					if (mobilebar) this._topbarObserver.observe(mobilebar);
				}
			});
		},
		beforeUnmount() {
			if (this._topbarObserver) this._topbarObserver.disconnect();
		},
		template: `
			<div class="ln-root ln-root-bare" v-if="bare"><main class="ln-main"><div class="ln-page"><slot></slot></div></main></div>
			<div class="ln-root" v-else>
				<div class="ln-scrim" v-if="railOpen" @click="railOpen = false"></div>
				<aside class="ln-rail" :class="{ on: railOpen }">
					<div class="ln-brand">
						<div class="ln-logo">f</div>
						<div>
							<div class="ln-brand-title">frshty</div>
							<div class="ln-brand-sub">{{ instance }}</div>
						</div>
					</div>
					<template v-for="section in sections" :key="section.title">
						<div class="ln-nav-section">
							<div class="ln-nav-title">{{ section.title }}</div>
							<a v-for="l in section.links" :key="l.href"
								 :href="l.href"
								 :class="['ln-navitem', { on: l.active }]">
								<span class="ln-nav-icon">{{ l.icon }}</span>
								<span>{{ l.label }}</span>
								<span v-if="l.count" class="ln-nav-count">{{ l.count }}</span>
							</a>
						</div>
					</template>
					<details class="ln-nav-more" :open="moreActive">
						<summary class="ln-nav-title">More</summary>
						<a v-for="l in moreLinks" :key="l.href"
							 :href="l.href"
							 :class="['ln-navitem', { on: l.active }]">
							<span class="ln-nav-icon">{{ l.icon }}</span>
							<span>{{ l.label }}</span>
							<span v-if="l.count" class="ln-nav-count">{{ l.count }}</span>
						</a>
					</details>
					<div class="ln-rail-foot">
						<div class="ln-avatar">{{ userInitials || (userName || instance).slice(0, 2).toUpperCase() }}</div>
						<div>
							<div class="ln-foot-name">{{ userName || instance }}</div>
							<div class="ln-foot-sub">● live</div>
						</div>
					</div>
				</aside>
				<main class="ln-main">
					<div class="ln-mobilebar">
						<button class="ln-mobilebar-btn" type="button"
										:aria-expanded="railOpen ? 'true' : 'false'"
										aria-label="Navigation"
										@click="railOpen = !railOpen">☰</button>
						<div class="ln-mobilebar-title">{{ breadcrumbs[breadcrumbs.length - 1] }}</div>
					</div>
					<div :class="['ln-page', width === 'wide' ? 'ln-page-wide' : '']">
						<div class="ln-topbar">
							<div class="ln-breadcrumb">
								<template v-for="(crumb, i) in breadcrumbs" :key="i">
									<span class="ln-bc-sep" v-if="i > 0">/</span>
									<span :class="i === breadcrumbs.length - 1 ? 'ln-bc-active' : ''">{{ crumb }}</span>
								</template>
							</div>
							<div class="ln-topbar-actions">
								<slot name="actions"></slot>
							</div>
						</div>
						<slot></slot>
					</div>
				</main>
			</div>
		`,
	};

	// Time-relative helper kept on window so existing pages can use it without
	// re-importing — frshty-nav.js had the same helper at $relTime.
	function relTime(ts) {
		const d = window.frshtyTime.toDate(ts);
		if (!d) return '';
		const secs = Math.floor((Date.now() - d.getTime()) / 1000);
		if (secs < 60) return 'just now';
		const mins = Math.floor(secs / 60);
		if (mins < 60) return `${mins}m ago`;
		const hrs = Math.floor(mins / 60);
		if (hrs < 24) return `${hrs}h ago`;
		const days = Math.floor(hrs / 24);
		if (days < 7) return `${days}d ago`;
		return d.toLocaleDateString();
	}

	function questionWarning(text) {
		if (!/\?\s*$/.test(text || '')) return '';
		return 'This objective ends with a question mark. The agent reads it as a question: '
			+ 'it answers and stops without making changes. State the outcome you want '
			+ 'if you want the agent to change something.';
	}

	window.FrshtyShell = FrshtyShell;
	window.relTime = relTime;
	window.frshtyQuestionWarning = questionWarning;

	// Compatibility wrapper around the existing frshtyApp helper from
	// frshty-nav.js: register <frshty-shell> globally and forward the
	// rest of the user's app config.
	const _prior = window.frshtyApp;
	window.frshtyApp = function (config) {
		const app = (_prior || ((c) => Vue.createApp(c)))(config);
		try {
			if (app && app.component) {
				app.component('frshty-shell', FrshtyShell);
				// Also expose $relTime globally
				if (app.config && app.config.globalProperties) {
					app.config.globalProperties.$relTime = relTime;
					app.config.globalProperties.$questionWarning = questionWarning;
				}
			}
		} catch (e) {}
		return app;
	};
})();
