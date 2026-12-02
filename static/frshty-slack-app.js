(function () {
	'use strict';

	const POLL_MS = 5000;
	const COUNTS_MS = 30000;
	const PAGE = 50;
	const GROUP_SECONDS = 300;
	const QUICK_REACTIONS = ['white_check_mark', 'eyes', 'raised_hands', '+1', 'joy'];
	const SKIN_TONES = { 2: '1F3FB', 3: '1F3FC', 4: '1F3FD', 5: '1F3FE', 6: '1F3FF' };

	const THREADS_PAGE = 10;
	const SUGGEST_MAX = 8;
	const SUGGEST_DELAY_MS = 120;
	const SPECIAL_MENTIONS = [
		{ id: 'here', about: 'Notify every online member in this channel.' },
		{ id: 'channel', about: 'Notify everyone in this channel.' },
		{ id: 'everyone', about: 'Notify everyone in this workspace.' },
	];

	const EMOJI_URL = 'https://cdn.jsdelivr.net/npm/emojibase-data@15.3.2/en/shortcodes/iamcal.json';

	let EMOJI = {};

	function esc(s) {
		return String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
	}

	function unescapeSlack(s) {
		return String(s || '').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');
	}

	function hexToChar(hex) {
		if (!/^[0-9a-f]{1,6}(-[0-9a-f]{1,6})*$/i.test(String(hex))) return '';
		const points = String(hex).split('-').map(h => parseInt(h, 16));
		let out;
		try {
			out = String.fromCodePoint(...points);
		} catch (e) {
			return '';
		}
		if (points.length === 1 && points[0] < 0x3300) out += '️';
		return esc(out);
	}

	function own(map, key) {
		return Object.prototype.hasOwnProperty.call(map, key) && typeof map[key] === 'string' ? map[key] : '';
	}

	function tsDate(ts) {
		return new Date(parseFloat(ts) * 1000);
	}

	function sameDay(a, b) {
		return a.getFullYear() === b.getFullYear() && a.getMonth() === b.getMonth() && a.getDate() === b.getDate();
	}

	function ordinal(n) {
		const s = ['th', 'st', 'nd', 'rd'];
		const v = n % 100;
		return n + (s[(v - 20) % 10] || s[v] || s[0]);
	}

	function escapeRe(s) {
		return String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
	}

	function safeUrl(url) {
		return /^(https?:|mailto:|tel:)/i.test(url) ? url : '#';
	}

	async function api(ws, method, params) {
		const r = await fetch(`/api/slack-app/${encodeURIComponent(ws)}/call/${method}`, {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: JSON.stringify(params || {}),
		});
		let data;
		try {
			data = await r.json();
		} catch (e) {
			data = { ok: false, error: `HTTP ${r.status}` };
		}
		return data;
	}

	const MessageRow = {
		props: ['m', 'compact', 'ctx', 'thread'],
		data() {
			return { editing: false, draft: '', picker: false };
		},
		computed: {
			isMine() {
				return this.ctx.me && this.m.user === this.ctx.me.id;
			},
			system() {
				return ['channel_join', 'channel_leave', 'channel_topic', 'channel_purpose', 'channel_name'].includes(this.m.subtype);
			},
		},
		methods: {
			startEdit() {
				this.draft = unescapeSlack(this.m.text);
				this.editing = true;
			},
			async saveEdit() {
				if (await this.ctx.editMessage(this.m, this.draft)) this.editing = false;
			},
			react(name) {
				this.picker = false;
				this.ctx.toggleReaction(this.m, name);
			},
		},
		template: `
		<div class="sk-msg" :class="{ compact: compact, system: system, highlight: ctx.highlightTs === m.ts }" :data-ts="m.ts">
			<div class="sk-actions" v-if="!editing">
				<button v-for="r in ctx.quickReactions" :key="r" class="sk-act" :title="':' + r + ':'" @click.stop="react(r)" v-html="ctx.emojiHtml(':' + r + ':')"></button>
				<button class="sk-act" title="Add reaction" @click.stop="picker = !picker">&#x263A;&#xFE0E;+</button>
				<button v-if="!thread" class="sk-act" title="Reply in thread" @click.stop="ctx.openThread(m)">&#x1F4AC;&#xFE0E;</button>
				<button v-if="isMine" class="sk-act" title="Edit message" @click.stop="startEdit">&#x270E;&#xFE0E;</button>
				<button v-if="isMine" class="sk-act" title="Delete message" @click.stop="ctx.deleteMessage(m)">&#x1F5D1;&#xFE0E;</button>
			</div>
			<form v-if="picker" class="sk-picker" @submit.prevent="react(ctx.pickerName($refs.pick.value))" @click.stop>
				<input ref="pick" placeholder="emoji name, e.g. tada" autofocus>
			</form>
			<div class="sk-msg-row">
				<div class="sk-gutter">
					<img v-if="!compact" class="sk-ava" :src="ctx.senderAvatar(m)" alt="" @click.stop="m.user && ctx.openProfile(m.user)">
					<span v-else class="sk-gutter-time" :title="ctx.fullTime(m.ts)">{{ ctx.clockShort(m.ts) }}</span>
				</div>
				<div class="sk-msg-body">
					<div class="sk-msg-meta" v-if="!compact">
						<b class="sk-name" @click.stop="m.user && ctx.openProfile(m.user)">{{ ctx.senderName(m) }}</b>
						<span v-if="m.bot_id && !m.user" class="sk-app">APP</span>
						<span v-if="ctx.senderStatus(m)" class="sk-status-emoji" v-html="ctx.senderStatus(m)"></span>
						<span class="sk-time" :title="ctx.fullTime(m.ts)">{{ ctx.clock(m.ts) }}</span>
					</div>
					<div v-if="editing" class="sk-edit-box">
						<textarea v-model="draft" @keydown.enter.exact.prevent="saveEdit" @keydown.esc="editing = false"></textarea>
						<div class="sk-edit-btns"><button class="sk-btn" @click="editing = false">Cancel</button><button class="sk-btn sk-btn-primary" @click="saveEdit">Save</button></div>
					</div>
					<template v-else>
						<div class="sk-text" v-html="ctx.renderMessage(m)"></div>
						<div class="sk-files" v-if="m.files && m.files.length">
							<template v-for="f in m.files" :key="f.id">
								<a v-if="ctx.isImage(f)" class="sk-file-img" :href="ctx.fileUrl(f.url_private)" target="_blank" rel="noopener">
									<img :src="ctx.fileUrl(f.thumb_480 || f.thumb_360 || f.url_private)" :alt="f.name" loading="lazy">
								</a>
								<a v-else-if="f.url_private" class="sk-file" :href="ctx.fileUrl(f.url_private)" target="_blank" rel="noopener">
									<span class="sk-file-ico">{{ (f.filetype || 'file').slice(0, 4).toUpperCase() }}</span>
									<span><b>{{ f.title || f.name }}</b><span class="sk-muted">{{ f.pretty_type || f.filetype }}</span></span>
								</a>
							</template>
						</div>
						<div class="sk-attach" v-for="(a, ai) in (m.attachments || [])" :key="ai" :style="{ borderLeftColor: a.color ? '#' + String(a.color).replace('#', '') : '#ddd' }">
							<div v-if="a.service_name || a.author_name" class="sk-attach-src">
								<img v-if="a.service_icon || a.author_icon" :src="a.service_icon || a.author_icon" alt="">{{ a.service_name || a.author_name }}
							</div>
							<a v-if="a.title" class="sk-attach-title" :href="ctx.safeUrl(a.title_link || a.from_url || '#')" target="_blank" rel="noopener">{{ a.title }}</a>
							<div v-if="a.text" class="sk-attach-text" v-html="ctx.renderText(a.text)"></div>
							<img v-if="a.image_url || a.thumb_url" class="sk-attach-img" :src="a.image_url || a.thumb_url" alt="" loading="lazy">
						</div>
						<div class="sk-reactions" v-if="m.reactions && m.reactions.length">
							<button v-for="r in m.reactions" :key="r.name" class="sk-reaction" :class="{ mine: ctx.reacted(r) }"
									:title="ctx.reactionTitle(r)" @click.stop="ctx.toggleReaction(m, r.name)">
								<span v-html="ctx.emojiHtml(':' + r.name + ':')"></span><span class="sk-rcount">{{ r.count }}</span>
							</button>
							<button class="sk-reaction sk-reaction-add" title="Add reaction" @click.stop="picker = !picker">&#x263A;&#xFE0E;+</button>
						</div>
						<button v-if="!thread && m.reply_count" class="sk-thread-link" @click.stop="ctx.openThread(m)">
							<img v-for="u in (m.reply_users || []).slice(0, 5)" :key="u" :src="ctx.avatar(u, 48)" alt="">
							<b>{{ m.reply_count }} {{ m.reply_count === 1 ? 'reply' : 'replies' }}</b>
							<span class="sk-muted" v-if="m.latest_reply">Last reply {{ ctx.ago(m.latest_reply) }}</span>
						</button>
					</template>
				</div>
			</div>
		</div>`,
	};

	const Composer = {
		props: ['ctx', 'placeholder', 'broadcast', 'channel'],
		emits: ['send'],
		data() {
			return { text: '', alsoSend: false, suggest: null, picked: {} };
		},
		methods: {
			onInput() {
				this.grow();
				this.findMention();
			},
			findMention() {
				const el = this.$refs.input;
				const caret = el ? el.selectionStart : this.text.length;
				const hit = this.text.slice(0, caret).match(/(^|\s)@([^\s@]{0,40})$/);
				clearTimeout(this._suggestTimer);
				if (!hit) { this.closeSuggest(); return; }
				const query = hit[2];
				const start = caret - query.length - 1;
				const seq = (this._suggestSeq || 0) + 1;
				this._suggestSeq = seq;
				this._suggestTimer = setTimeout(async () => {
					const items = await this.ctx.suggestPeople(query, this.channel);
					if (seq !== this._suggestSeq) return;
					this.suggest = items.length ? { start, end: caret, items, index: 0 } : null;
				}, SUGGEST_DELAY_MS);
			},
			closeSuggest() {
				this._suggestSeq = (this._suggestSeq || 0) + 1;
				clearTimeout(this._suggestTimer);
				this.suggest = null;
			},
			onKey(e) {
				const sg = this.suggest;
				if (sg && (e.key === 'ArrowDown' || e.key === 'ArrowUp')) {
					e.preventDefault();
					sg.index = (sg.index + (e.key === 'ArrowDown' ? 1 : sg.items.length - 1)) % sg.items.length;
				} else if (sg && (e.key === 'Enter' || e.key === 'Tab') && !e.shiftKey) {
					e.preventDefault();
					this.choose(sg.items[sg.index]);
				} else if (sg && e.key === 'Escape') {
					e.stopPropagation();
					this.closeSuggest();
				} else if (e.key === 'Enter' && !e.shiftKey && !e.altKey && !e.ctrlKey && !e.metaKey) {
					e.preventDefault();
					this.submit();
				}
			},
			choose(item) {
				const sg = this.suggest;
				const el = this.$refs.input;
				const end = el ? el.selectionStart : sg && sg.end;
				if (!sg || !item || !/^@[^\s@]*$/.test(this.text.slice(sg.start, end))) { this.closeSuggest(); return; }
				const token = item.special ? `<!${item.id}>` : `<@${item.id}>`;
				let label = '@' + item.label;
				if (this.picked[label] && this.picked[label] !== token) label = `@${item.label} (${item.about || item.id})`;
				for (let n = 2; this.picked[label] && this.picked[label] !== token; n++) label = `@${item.label} (${item.about || item.id}) ${n}`;
				this.picked[label] = token;
				this.text = this.text.slice(0, sg.start) + label + ' ' + this.text.slice(end);
				const caret = sg.start + label.length + 1;
				this.closeSuggest();
				this.$nextTick(() => { const el = this.$refs.input; el.focus(); el.selectionStart = el.selectionEnd = caret; this.grow(); });
			},
			encode(text) {
				const labels = Object.keys(this.picked).sort((a, b) => b.length - a.length);
				let out = text;
				for (const label of labels) {
					out = out.replace(new RegExp(escapeRe(label) + '(?=$|[^\\w.\'-])', 'g'), this.picked[label]);
				}
				return out;
			},
			wrap(left, right) {
				const el = this.$refs.input;
				const a = el.selectionStart, b = el.selectionEnd;
				this.text = this.text.slice(0, a) + left + this.text.slice(a, b) + (right == null ? left : right) + this.text.slice(b);
				this.$nextTick(() => { el.focus(); el.selectionStart = a + left.length; el.selectionEnd = b + left.length; });
			},
			submit() {
				const text = this.text.trim();
				if (!text) return;
				this.$emit('send', { text: this.encode(text), broadcast: this.alsoSend });
				this.text = '';
				this.picked = {};
				this.closeSuggest();
				this.alsoSend = false;
				this.$nextTick(this.grow);
			},
			grow() {
				const el = this.$refs.input;
				if (!el) return;
				el.style.height = 'auto';
				el.style.height = Math.min(el.scrollHeight, 300) + 'px';
			},
		},
		template: `
		<div class="sk-composer">
			<div class="sk-suggest" v-if="suggest" @mousedown.prevent>
				<button v-for="(item, i) in suggest.items" :key="item.id" class="sk-suggest-item" :class="{ active: i === suggest.index }"
						@mouseenter="suggest.index = i" @click.stop="choose(item)">
					<span v-if="item.special" class="sk-suggest-ava sk-suggest-at">@</span>
					<img v-else class="sk-suggest-ava" :src="ctx.avatar(item.id, 48)" alt="">
					<b>{{ item.label }}</b>
					<span v-if="!item.special" class="sk-presence-inline" :class="{ away: ctx.presence[item.id] !== 'active' }"></span>
					<span class="sk-muted sk-suggest-about">{{ item.about }}</span>
				</button>
			</div>
			<div class="sk-compose-box">
				<div class="sk-compose-tools">
					<button title="Bold" @click="wrap('*')"><b>B</b></button>
					<button title="Italic" @click="wrap('_')"><i>I</i></button>
					<button title="Strikethrough" @click="wrap('~')"><s>S</s></button>
					<button title="Code" @click="wrap('\`')">&lt;/&gt;</button>
					<button title="Code block" @click="wrap('\`\`\`')">&#x2630;&#xFE0E;</button>
					<button title="Blockquote" @click="wrap('> ', '')">&#x275D;&#xFE0E;</button>
				</div>
				<textarea ref="input" v-model="text" rows="1" :placeholder="placeholder" @input="onInput"
						  @keydown="onKey" @blur="closeSuggest" @click="findMention"></textarea>
				<div class="sk-compose-foot">
					<label v-if="broadcast" class="sk-broadcast"><input type="checkbox" v-model="alsoSend"> Also send to #{{ broadcast }}</label>
					<span v-else></span>
					<button class="sk-send" :class="{ ready: text.trim() }" :disabled="!text.trim()" title="Send now" @click="submit">&#x27A4;&#xFE0E;</button>
				</div>
			</div>
		</div>`,
	};

	const app = Vue.createApp({
		data() {
			return {
				workspaces: [],
				teams: {},
				ws: '',
				signedIn: true,
				loadError: '',
				me: null,
				myPresence: 'active',
				myStatus: { emoji: '', text: '' },
				convs: [],
				booted: false,
				counts: {},
				users: {},
				presence: {},
				customEmoji: {},
				channelId: '',
				channelInfo: null,
				messages: [],
				hasMore: false,
				loadingOlder: false,
				unreadMark: '',
				highlightTs: '',
				thread: null,
				threadMessages: [],
				threadsView: [],
				threadsLoaded: false,
				threadsHasMore: false,
				threadCounts: {},
				members: {},
				people: {},
				pane: '',
				profileUser: null,
				view: 'channel',
				searchQuery: '',
				searchResults: null,
				menu: '',
				modal: '',
				modalError: '',
				statusForm: { emoji: '', text: '' },
				profileForm: {},
				collapsed: { channels: false, dms: false },
				toast: '',
				quickReactions: QUICK_REACTIONS.slice(0, 3),
				statusPresets: [
					{ emoji: ':spiral_calendar_pad:', text: 'In a meeting' },
					{ emoji: ':car:', text: 'Commuting' },
					{ emoji: ':face_with_thermometer:', text: 'Out sick' },
					{ emoji: ':palm_tree:', text: 'Vacationing' },
					{ emoji: ':house_with_garden:', text: 'Working remotely' },
				],
			};
		},
		watch: {
			team() {
				this.updateTitle();
			},
		},
		computed: {
			ctx() {
				return this;
			},
			team() {
				return this.teams[this.ws] || null;
			},
			channel() {
				return this.convs.find(c => c.id === this.channelId) || null;
			},
			threadChannel() {
				return this.thread ? this.convs.find(c => c.id === this.thread.channel) || null : null;
			},
			channels() {
				return this.convs.filter(c => !c.is_im && !c.is_mpim && !c.is_archived)
					.sort((a, b) => (a.name || '').localeCompare(b.name || ''));
			},
			dms() {
				const counted = Object.keys(this.counts).length > 0;
				const latest = c => counted ? parseFloat((this.counts[c.id] || {}).latest || 0) : (c.updated || 0) / 1000;
				return this.convs.filter(c => (c.is_im && !c.is_user_deleted) || c.is_mpim)
					.filter(c => this.booted || latest(c) > 0 || c.id === this.channelId || (c.is_im && this.me && c.user === this.me.id))
					.sort((a, b) => latest(b) - latest(a))
					.slice(0, 40);
			},
		},
		methods: {
			say(text) {
				this.toast = text;
				clearTimeout(this._toast);
				this._toast = setTimeout(() => { this.toast = ''; }, 4000);
			},
			goBack() {
				history.back();
			},
			goForward() {
				history.forward();
			},
			closeMenus() {
				this.menu = '';
			},
			initials(name) {
				return String(name || '?').split(/\s+/).map(w => w[0]).join('').slice(0, 2).toUpperCase();
			},
			badge(ws) {
				const n = (this.teams[ws] || {}).mentions || 0;
				return n > 9 ? '9+' : n || '';
			},
			toggleSection(name) {
				this.collapsed[name] = !this.collapsed[name];
			},
			storeGet(key) {
				try { return localStorage.getItem(key); } catch (e) { return null; }
			},
			storeSet(key, value) {
				try { localStorage.setItem(key, value); } catch (e) { /* storage blocked */ }
			},

			async call(method, params) {
				const data = await api(this.ws, method, params);
				if (!data.ok) this.say(`Slack ${method}: ${data.error || 'failed'}`);
				return data;
			},

			async loadWorkspaces() {
				const r = await fetch('/api/slack-app/workspaces');
				const data = await r.json();
				this.workspaces = data.workspaces || [];
				this.workspaces.filter(w => w.signed_in).forEach(async w => {
					const [info, counts] = await Promise.all([api(w.workspace, 'team.info'), api(w.workspace, 'client.counts')]);
					const team = info.ok ? info.team : { name: w.workspace, domain: w.workspace };
					this.teams[w.workspace] = {
						name: team.name, domain: team.domain, url: team.url || `https://${w.workspace}.slack.com/`,
						icon: team.icon && !team.icon.image_default ? (team.icon.image_88 || team.icon.image_68) : '',
						mentions: counts.ok ? this.mentionTotal(counts) : 0,
						off: ['invalid_auth', 'not_authed', 'account_inactive'].includes(info.error),
					};
				});
			},

			mentionTotal(counts) {
				return [...(counts.channels || []), ...(counts.mpims || []), ...(counts.ims || []), counts.threads || {}]
					.reduce((n, c) => n + (c.mention_count || 0), 0);
			},

			routeFromHash() {
				const parts = location.hash.replace(/^#\/?/, '').split('/');
				return { ws: decodeURIComponent(parts[0] || ''), channel: decodeURIComponent(parts[1] || ''), thread: decodeURIComponent(parts[2] || '') };
			},

			setHash() {
				const parts = this.view === 'threads' ? [this.ws, 'threads']
					: [this.ws, this.channelId].concat(this.pane === 'thread' && this.thread ? [this.thread.ts] : []);
				const hash = '#/' + parts.map(encodeURIComponent).join('/');
				if (location.hash !== hash) history.pushState(null, '', hash);
			},

			async openWorkspace(ws, channel, threadTs) {
				if (!ws) return;
				const entry = this.workspaces.find(w => w.workspace === ws);
				if (!entry) return;
				const switching = ws !== this.ws;
				this.ws = ws;
				this.storeSet('sk-ws', ws);
				this.menu = '';
				if (switching) {
					this.signedIn = entry.signed_in;
					this.loadError = '';
					this.me = null; this.convs = []; this.counts = {};
					this.users = {}; this.presence = {}; this.customEmoji = {};
					this.channelId = ''; this.messages = []; this.pane = ''; this.thread = null;
					this.threadsView = []; this.threadsLoaded = false; this.threadsHasMore = false; this.threadCounts = {}; this.members = {}; this.people = {};
					this.searchResults = null; this.view = 'channel';
					if (!entry.signed_in) { this.updateTitle(); return; }
					const auth = await api(ws, 'auth.test');
					if (!auth.ok) {
						this.signedIn = false;
						this.loadError = `Signed out of this workspace (${auth.error}).`;
						return;
					}
					this.me = { id: auth.user_id, team: auth.team_id, enterprise: auth.enterprise_id || '' };
					await Promise.all([this.loadUsers([auth.user_id]), this.loadConversations(), this.loadCounts(), this.loadEmoji(), this.loadMyPresence()]);
					this.loadDmPeople();
				}
				if (channel === 'threads') return this.openThreads();
				const target = channel || this.storeGet('sk-ch-' + ws) || (this.channels.find(c => c.is_general) || this.channels[0] || {}).id;
				if (target) await this.openChannel(target, threadTs);
			},

			async loadConversations() {
				const boot = await api(this.ws, 'client.userBoot');
				if (boot.ok) {
					this.booted = true;
					this.convs = [...(boot.channels || []), ...(boot.ims || [])];
					return;
				}
				this.booted = false;
				let cursor = '';
				const all = [];
				do {
					const r = await this.call('users.conversations', {
						types: 'public_channel,private_channel,mpim,im', exclude_archived: 'true', limit: 200, cursor,
					});
					if (!r.ok) break;
					all.push(...(r.channels || []));
					cursor = (r.response_metadata || {}).next_cursor || '';
				} while (cursor);
				this.convs = all;
			},

			loadDmPeople() {
				const people = this.dms.filter(c => c.is_im).map(c => c.user);
				this.loadUsers(people);
				this.loadPresence(people);
			},

			async loadCounts() {
				const r = await api(this.ws, 'client.counts');
				if (!r.ok) return;
				const counts = {};
				for (const c of [...(r.channels || []), ...(r.mpims || []), ...(r.ims || [])]) counts[c.id] = c;
				this.counts = counts;
				this.threadCounts = r.threads || {};
				if (this.teams[this.ws]) this.teams[this.ws].mentions = this.mentionTotal(r);
			},

			async loadEmoji() {
				const r = await api(this.ws, 'emoji.list');
				if (r.ok) this.customEmoji = r.emoji || {};
			},

			async loadMyPresence() {
				const [p, prof] = await Promise.all([api(this.ws, 'users.getPresence'), api(this.ws, 'users.profile.get')]);
				if (p.ok) {
					this.myPresence = p.manual_away ? 'away' : p.presence;
					this.presence[this.me.id] = this.myPresence;
				}
				if (prof.ok) this.myStatus = { emoji: prof.profile.status_emoji || '', text: prof.profile.status_text || '' };
			},

			async loadPresence(ids) {
				const want = [...new Set(ids)].filter(id => id && !(id in this.presence));
				for (const id of want) this.presence[id] = '';
				await this.pool(want, async id => {
					const r = await api(this.ws, 'users.getPresence', { user: id });
					if (r.ok) this.presence[id] = r.presence;
				});
			},

			async loadUsers(ids) {
				const ws = this.ws;
				const want = [...new Set(ids)].filter(id => id && /^[UW]/.test(id) && !(id in this.users));
				for (const id of want) this.users[id] = null;
				await this.pool(want, async id => {
					const r = await api(ws, 'users.info', { user: id });
					if (ws !== this.ws) return;
					if (r.ok) this.users[id] = r.user;
					else delete this.users[id];
				});
			},

			async pool(items, fn) {
				let i = 0;
				const worker = async () => { while (i < items.length) await fn(items[i++]); };
				await Promise.all(Array.from({ length: Math.min(8, items.length) }, worker));
			},

			usersIn(messages) {
				const ids = [];
				for (const m of messages) {
					ids.push(m.user, ...(m.reply_users || []));
					for (const r of m.reactions || []) ids.push(...(r.users || []));
					const text = m.text || '';
					for (const hit of text.matchAll(/<@([UW][A-Z0-9]+)/g)) ids.push(hit[1]);
				}
				return ids;
			},

			async openChannel(id, threadTs) {
				const ws = this.ws;
				this.view = 'channel';
				this.menu = '';
				if (id !== this.channelId || !this.messages.length) {
					this.channelId = id;
					this.storeSet('sk-ch-' + ws, id);
					this.messages = []; this.channelInfo = null; this.hasMore = false; this.unreadMark = '';
					if (!this.convs.find(c => c.id === id)) {
						const info = await this.call('conversations.info', { channel: id });
						if (info.ok) this.convs.push(info.channel);
					}
					const lastRead = (this.counts[id] || {}).last_read || '';
					const [hist, info] = await Promise.all([
						this.call('conversations.history', { channel: id, limit: PAGE }),
						api(ws, 'conversations.info', { channel: id, include_num_members: 'true' }),
					]);
					if (ws !== this.ws || id !== this.channelId) return;
					if (info.ok) this.channelInfo = info.channel;
					if (hist.ok) {
						this.messages = this.visible(hist.messages).reverse();
						this.hasMore = !!hist.has_more;
						const firstUnread = this.messages.find(m => lastRead && parseFloat(m.ts) > parseFloat(lastRead) && (!this.me || m.user !== this.me.id));
						this.unreadMark = firstUnread ? firstUnread.ts : '';
						this.loadUsers(this.usersIn(this.messages));
						if (this.channel && this.channel.is_im) this.loadUsers([this.channel.user]);
						this.$nextTick(() => this.scrollToEnd());
						this.markRead();
					}
				}
				if (threadTs) {
					const root = this.messages.find(m => m.ts === threadTs) || { ts: threadTs };
					this.openThread(root);
				} else {
					this.setHash();
				}
				this.updateTitle();
			},

			visible(messages) {
				return (messages || []).filter(m => m.subtype !== 'tombstone');
			},

			scrollToEnd() {
				const el = this.$refs.list;
				if (el) el.scrollTop = el.scrollHeight;
			},

			atBottom() {
				const el = this.$refs.list;
				return !el || el.scrollHeight - el.scrollTop - el.clientHeight < 80;
			},

			async onScroll() {
				const el = this.$refs.list;
				if (!el || el.scrollTop > 200 || !this.hasMore || this.loadingOlder || !this.messages.length) return;
				this.loadingOlder = true;
				const id = this.channelId;
				const r = await api(this.ws, 'conversations.history', { channel: id, limit: PAGE, latest: this.messages[0].ts });
				this.loadingOlder = false;
				if (!r.ok || id !== this.channelId) return;
				const before = el.scrollHeight;
				this.messages = this.visible(r.messages).reverse().concat(this.messages);
				this.hasMore = !!r.has_more;
				this.loadUsers(this.usersIn(r.messages));
				this.$nextTick(() => { el.scrollTop += el.scrollHeight - before; });
			},

			async markRead() {
				const last = this.messages[this.messages.length - 1];
				if (!last) return;
				const c = this.counts[this.channelId];
				if (c && parseFloat(c.last_read || 0) >= parseFloat(last.ts)) return;
				const r = await api(this.ws, 'conversations.mark', { channel: this.channelId, ts: last.ts });
				if (r.ok) {
					this.counts[this.channelId] = Object.assign({}, c || {}, { last_read: last.ts, has_unreads: false, mention_count: 0 });
					if (this.teams[this.ws]) {
						this.teams[this.ws].mentions = Object.values(this.counts).concat([this.threadCounts])
							.reduce((n, x) => n + (x.mention_count || 0), 0);
					}
				}
			},

			async refreshChannel() {
				if (!this.channelId || this.view !== 'channel' || document.hidden) return;
				const id = this.channelId;
				const ws = this.ws;
				const recent = this.messages.slice(-PAGE);
				const r = await api(ws, 'conversations.history', { channel: id, limit: PAGE, oldest: recent.length ? recent[0].ts : '0', inclusive: 'true' });
				if (!r.ok || ws !== this.ws || id !== this.channelId) return;
				const stick = this.atBottom();
				const fresh = this.visible(r.messages).reverse();
				const keep = recent.length ? this.messages.slice(0, this.messages.length - recent.length) : [];
				this.loadUsers(this.usersIn(this.messages));
				const changed = JSON.stringify(fresh) !== JSON.stringify(recent);
				if (!changed) return;
				this.messages = keep.concat(fresh);
				this.loadUsers(this.usersIn(fresh));
				if (stick) this.$nextTick(() => this.scrollToEnd());
				this.markRead();
			},

			chOf(m) {
				return m && typeof m.channel === 'string' && m.channel ? m.channel : this.channelId;
			},

			async openThread(m) {
				const root = Object.assign({}, m, { channel: this.chOf(m) });
				this.thread = root;
				this.pane = 'thread';
				this.threadMessages = m.text != null ? [root] : [];
				this.setHash();
				await this.refreshThread(true);
			},

			async refreshThread(scroll) {
				if (this.pane !== 'thread' || !this.thread || document.hidden) return;
				const root = this.thread;
				let cursor = '';
				const all = [];
				do {
					const r = await api(this.ws, 'conversations.replies', { channel: root.channel, ts: root.ts, limit: 200, cursor });
					if (!r.ok) { if (scroll) this.say(`Slack conversations.replies: ${r.error}`); return; }
					all.push(...r.messages.map(x => Object.assign(x, { channel: root.channel })));
					cursor = r.has_more ? (r.response_metadata || {}).next_cursor || '' : '';
				} while (cursor);
				if (this.thread !== root) return;
				if (all.length) this.markThread(root.channel, all[0], all[all.length - 1].ts);
				const el = this.$refs.threadList;
				const stick = scroll || !el || el.scrollHeight - el.scrollTop - el.clientHeight < 80;
				if (JSON.stringify(all) === JSON.stringify(this.threadMessages)) return;
				this.threadMessages = this.visible(all);
				this.loadUsers(this.usersIn(all));
				if (stick) this.$nextTick(() => { const t = this.$refs.threadList; if (t) t.scrollTop = t.scrollHeight; });
			},

			async markThread(channel, root, ts) {
				if (!root.subscribed || parseFloat(root.last_read || 0) >= parseFloat(ts)) return;
				const r = await api(this.ws, 'subscriptions.thread.mark', { channel, thread_ts: root.thread_ts || root.ts, ts, read: '1' });
				if (!r.ok) { this.say(`Slack subscriptions.thread.mark: ${r.error}`); return; }
				root.last_read = ts;
				this.loadCounts();
			},

			async openThreads() {
				this.view = 'threads';
				this.menu = '';
				if (this.pane === 'thread') this.pane = '';
				this.setHash();
				this.updateTitle();
				await this.loadThreads();
			},

			async loadThreads(more) {
				const ws = this.ws;
				const older = this.threadsView[this.threadsView.length - 1];
				if (more && !older) return;
				const want = more ? 1 : Math.max(1, this.threadsView.length);
				const raw = [];
				let cursor = more ? older.root.latest_reply : '';
				let hasMore = false;
				do {
					const params = { limit: THREADS_PAGE };
					if (cursor) params.current_ts = cursor;
					const r = await this.call('subscriptions.thread.getView', params);
					if (!r.ok || ws !== this.ws) return;
					const page = r.threads || [];
					raw.push(...page);
					hasMore = !!r.has_more && page.length > 0;
					cursor = hasMore ? page[page.length - 1].root_msg.latest_reply : '';
				} while (hasMore && raw.length < want);
				const seen = new Set();
				const threads = raw.filter(t => {
					const k = t.root_msg.channel + '/' + t.root_msg.ts;
					if (seen.has(k)) return false;
					seen.add(k);
					return true;
				}).map(t => {
					const root = t.root_msg;
					const byTs = {};
					for (const x of [...(t.latest_replies || []), ...(t.unread_replies || [])]) byTs[x.ts] = Object.assign(x, { channel: root.channel });
					const replies = Object.values(byTs).sort((a, b) => parseFloat(a.ts) - parseFloat(b.ts));
					return { root, replies, unread: (t.unread_replies || []).length };
				});
				this.threadsLoaded = true;
				const missing = [...new Set(threads.map(t => t.root.channel))].filter(id => !this.convs.find(c => c.id === id));
				await this.pool(missing, async id => {
					const info = await api(ws, 'conversations.info', { channel: id });
					if (info.ok && ws === this.ws && !this.convs.find(c => c.id === id)) this.convs.push(info.channel);
				});
				if (ws !== this.ws) return;
				const key = t => t.root.channel + '/' + t.root.ts;
				const fresh = new Set(threads.map(key));
				const kept = this.threadsView.filter(t => !fresh.has(key(t)));
				const oldest = threads.length ? parseFloat(threads[threads.length - 1].root.latest_reply) : Infinity;
				const merged = more ? kept.concat(threads)
					: threads.concat(hasMore ? kept.filter(t => parseFloat(t.root.latest_reply) <= oldest) : []);
				this.threadsHasMore = hasMore;
				if (JSON.stringify(merged) !== JSON.stringify(this.threadsView)) this.threadsView = merged;
				this.loadUsers(this.usersIn(threads.flatMap(t => [t.root, ...t.replies])));
				if (this.view !== 'threads' || document.hidden) return;
				for (const t of threads) {
					const last = t.replies[t.replies.length - 1];
					if (t.unread && last) this.markThread(t.root.channel, t.root, last.ts);
				}
			},

			threadTitle(id) {
				const c = this.convs.find(x => x.id === id);
				if (!c) return id;
				return c.is_im || c.is_mpim ? this.channelTitle(c) : '#' + this.channelTitle(c);
			},

			async channelMembers(id) {
				if (!id) return new Set();
				if (!this.members[id]) {
					const r = await api(this.ws, 'conversations.members', { channel: id, limit: 500 });
					this.members[id] = new Set(r.ok ? r.members || [] : []);
				}
				return this.members[id];
			},

			async suggestPeople(query, channelId) {
				const ws = this.ws;
				const q = query.toLowerCase();
				const c = this.convs.find(x => x.id === channelId);
				const specials = c && !c.is_im && !c.is_mpim
					? SPECIAL_MENTIONS.filter(x => x.id.startsWith(q)).map(x => ({ id: x.id, label: x.id, about: x.about, special: true }))
					: [];
				const team = this.me && (this.me.enterprise || this.me.team);
				const [members, found] = await Promise.all([
					this.channelMembers(channelId),
					team ? fetch(`/api/slack-app/${encodeURIComponent(ws)}/users/search`, {
						method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ team, query }),
					}).then(r => r.json()).catch(e => ({ ok: false, error: String(e) })) : { ok: false },
				]);
				if (ws !== this.ws) return [];
				if (found.ok) for (const u of found.results || []) this.people[u.id] = u;
				const label = u => {
					const p = u.profile || {};
					return p.display_name || p.real_name || u.real_name || u.name || u.id;
				};
				const pool = {};
				for (const u of Object.values(this.users).concat(Object.values(this.people))) {
					if (u && u.id && !u.deleted && !u.is_bot && !pool[u.id]) pool[u.id] = u;
				}
				const score = u => {
					const names = [label(u), (u.profile || {}).real_name, u.real_name, u.name].filter(Boolean).map(n => n.toLowerCase());
					if (q && !names.some(n => n.includes(q))) return -1;
					const prefix = !q || names.some(n => n.startsWith(q) || n.split(/\s+/).some(w => w.startsWith(q)));
					return (members.has(u.id) ? 4 : 0) + (prefix ? 2 : 0) + (u.id in this.users ? 1 : 0);
				};
				const people = Object.values(pool).map(u => ({ u, s: score(u) })).filter(x => x.s >= 0)
					.sort((a, b) => b.s - a.s || label(a.u).localeCompare(label(b.u)))
					.slice(0, SUGGEST_MAX)
					.map(({ u }) => {
						const real = (u.profile || {}).real_name || u.real_name || '';
						return { id: u.id, label: label(u), about: real === label(u) ? '' : real };
					});
				this.loadUsers(people.map(x => x.id));
				this.loadPresence(people.map(x => x.id));
				return people.concat(specials).slice(0, SUGGEST_MAX);
			},

			async sendMessage(draft, threadTs, channel) {
				const target = channel || this.channelId;
				const params = { channel: target, text: draft.text };
				if (threadTs) params.thread_ts = threadTs;
				if (threadTs && draft.broadcast) params.reply_broadcast = 'true';
				const r = await this.call('chat.postMessage', params);
				if (!r.ok) return;
				if (threadTs && this.thread && this.thread.ts === threadTs) await this.refreshThread(true);
				if (this.view === 'threads') { await this.loadThreads(); return; }
				if (target !== this.channelId) return;
				await this.refreshChannel();
				this.$nextTick(() => this.scrollToEnd());
			},

			async editMessage(m, text) {
				const r = await this.call('chat.update', { channel: this.chOf(m), ts: m.ts, text });
				if (!r.ok) return false;
				m.text = r.text;
				m.blocks = r.message && r.message.blocks;
				m.edited = { user: this.me.id, ts: String(Date.now() / 1000) };
				return true;
			},

			async deleteMessage(m) {
				if (!confirm('Are you sure you want to delete this message? This cannot be undone.')) return;
				const r = await this.call('chat.delete', { channel: this.chOf(m), ts: m.ts });
				if (!r.ok) return;
				this.messages = this.messages.filter(x => x.ts !== m.ts);
				this.threadMessages = this.threadMessages.filter(x => x.ts !== m.ts);
				this.threadsView = this.threadsView.filter(t => t.root.ts !== m.ts)
					.map(t => Object.assign({}, t, { replies: t.replies.filter(x => x.ts !== m.ts) }));
				if (this.thread && this.thread.ts === m.ts) this.pane = '';
			},

			reacted(r) {
				return !!(this.me && (r.users || []).includes(this.me.id));
			},

			reactionTitle(r) {
				const names = (r.users || []).map(u => this.me && u === this.me.id ? 'You' : this.userName(u));
				return `${names.join(', ')} reacted with :${r.name}:`;
			},

			pickerName(value) {
				return String(value || '').trim().replace(/^:|:$/g, '');
			},

			async toggleReaction(m, name) {
				if (!name) return;
				const existing = (m.reactions || []).find(r => r.name === name);
				const mine = existing && this.reacted(existing);
				const r = await this.call(mine ? 'reactions.remove' : 'reactions.add', { channel: this.chOf(m), timestamp: m.ts, name });
				if (!r.ok) return;
				const reactions = (m.reactions || []).map(x => Object.assign({}, x, { users: [...(x.users || [])] }));
				let target = reactions.find(x => x.name === name);
				if (mine) {
					target.count -= 1;
					target.users = target.users.filter(u => u !== this.me.id);
				} else if (target) {
					target.count += 1;
					target.users.push(this.me.id);
				} else {
					reactions.push({ name, count: 1, users: [this.me.id] });
				}
				m.reactions = reactions.filter(x => x.count > 0);
			},

			async openProfile(userId) {
				if (!userId) return;
				this.profileUser = this.users[userId] || { id: userId, profile: {} };
				this.pane = 'profile';
				const [r, prof, p] = await Promise.all([
					this.call('users.info', { user: userId }),
					api(this.ws, 'users.profile.get', { user: userId }),
					api(this.ws, 'users.getPresence', { user: userId }),
				]);
				if (p.ok) this.presence[userId] = p.presence;
				if (!r.ok) return;
				this.users[userId] = prof.ok ? Object.assign({}, r.user, { profile: Object.assign({}, r.user.profile, prof.profile) }) : r.user;
				if (this.profileUser && this.profileUser.id === userId) this.profileUser = this.users[userId];
			},

			async messageUser(userId) {
				const existing = this.convs.find(c => c.is_im && c.user === userId);
				if (existing) return this.openChannel(existing.id);
				const r = await this.call('conversations.open', { users: userId });
				if (!r.ok) return;
				if (!this.convs.find(c => c.id === r.channel.id)) this.convs.push(Object.assign({ is_im: true, user: userId }, r.channel));
				this.openChannel(r.channel.id);
			},

			openStatus() {
				this.menu = '';
				this.modalError = '';
				this.statusForm = { emoji: this.myStatus.emoji, text: this.myStatus.text };
				this.modal = 'status';
			},

			async saveStatus() {
				let emoji = this.statusForm.emoji.trim();
				if (emoji && !/^:.*:$/.test(emoji)) emoji = `:${emoji.replace(/:/g, '')}:`;
				if (!emoji && this.statusForm.text.trim()) emoji = ':speech_balloon:';
				const r = await api(this.ws, 'users.profile.set', { profile: { status_text: this.statusForm.text.trim(), status_emoji: emoji, status_expiration: 0 } });
				if (!r.ok) { this.modalError = r.error; return; }
				this.myStatus = { emoji: r.profile.status_emoji || '', text: r.profile.status_text || '' };
				this.refreshMe(r.profile);
				this.modal = '';
			},

			async clearStatus() {
				this.statusForm = { emoji: '', text: '' };
				await this.saveStatus();
			},

			refreshMe(profile) {
				if (this.me && this.users[this.me.id]) {
					this.users[this.me.id] = Object.assign({}, this.users[this.me.id], { profile: Object.assign({}, this.users[this.me.id].profile, profile) });
					if (this.profileUser && this.profileUser.id === this.me.id) this.profileUser = this.users[this.me.id];
				}
			},

			async togglePresence() {
				const next = this.myPresence === 'away' ? 'auto' : 'away';
				const r = await this.call('users.setPresence', { presence: next });
				if (!r.ok) return;
				this.myPresence = next === 'away' ? 'away' : 'active';
				this.presence[this.me.id] = this.myPresence;
				this.menu = '';
			},

			async openEditProfile() {
				this.menu = '';
				this.modalError = '';
				const form = p => ({
					real_name: p.real_name || '', display_name: p.display_name || '', title: p.title || '',
					pronunciation: p.pronunciation || '', pronouns: p.pronouns || '', phone: p.phone || '',
				});
				this.profileForm = form(((this.users[this.me.id] || {}).profile) || {});
				this.modal = 'edit';
				const r = await this.call('users.profile.get');
				if (r.ok && this.modal === 'edit') this.profileForm = form(r.profile);
			},

			async saveProfile() {
				const r = await api(this.ws, 'users.profile.set', { profile: this.profileForm });
				if (!r.ok) { this.modalError = r.error; return; }
				this.refreshMe(r.profile);
				this.modal = '';
				this.say('Your profile was updated.');
			},

			async runSearch() {
				const query = this.searchQuery.trim();
				if (!query || !this.signedIn) return;
				const r = await this.call('search.messages', { query, count: 40, sort: 'timestamp', sort_dir: 'desc' });
				if (!r.ok) return;
				const matches = (r.messages || {}).matches || [];
				this.searchResults = { query, matches };
				this.loadUsers(this.usersIn(matches));
				this.view = 'search';
				this.pane = '';
			},

			async openSearchHit(m) {
				const channelId = m.channel && m.channel.id;
				if (!channelId) return;
				const threadTs = (m.permalink || '').match(/thread_ts=([0-9.]+)/);
				this.channelId = '';
				await this.openChannel(channelId, threadTs ? threadTs[1] : '');
				this.highlightTs = m.ts;
				this.$nextTick(() => {
					const el = document.querySelector(`.sk-main [data-ts="${m.ts}"]`);
					if (el) el.scrollIntoView({ block: 'center' });
				});
				setTimeout(() => { this.highlightTs = ''; }, 4000);
			},

			updateTitle() {
				const team = this.team;
				const teamName = team ? team.name : this.ws;
				const c = this.channel;
				if (this.view === 'threads') { document.title = `Threads - ${teamName} - Slack`; return; }
				if (!c) { document.title = `${teamName} - Slack`; return; }
				const kind = c.is_im || c.is_mpim ? 'DM' : 'Channel';
				document.title = `${this.channelTitle(c)} (${kind}) - ${teamName} - Slack`;
			},

			isUnread(id) {
				const c = this.counts[id];
				return !!(c && c.has_unreads && id !== this.channelId);
			},

			mentions(id) {
				const c = this.counts[id];
				return c && id !== this.channelId ? c.mention_count || 0 : 0;
			},

			mpimCount(c) {
				return String(c.name || '').replace(/^mpdm-/, '').replace(/-\d+$/, '').split('--').length - 1;
			},

			channelTitle(c) {
				if (!c) return '';
				if (c.is_im) return this.userName(c.user);
				if (c.is_mpim) {
					const handles = String(c.name || '').replace(/^mpdm-/, '').replace(/-\d+$/, '').split('--');
					const mine = this.me && this.users[this.me.id] ? this.users[this.me.id].name : '';
					return handles.filter(h => h !== mine).join(', ');
				}
				return c.name || c.id;
			},

			userName(id) {
				const u = this.users[id];
				if (!u) return id || '';
				const p = u.profile || {};
				return p.display_name || p.real_name || u.real_name || u.name || id;
			},

			realName(id) {
				const u = this.users[id];
				if (!u) return id || '';
				const p = u.profile || {};
				return p.real_name || u.real_name || p.display_name || u.name || id;
			},

			avatar(id, size) {
				const u = this.users[id];
				const p = (u && u.profile) || {};
				const key = size >= 512 ? 'image_512' : size >= 192 ? 'image_192' : size >= 72 ? 'image_72' : 'image_48';
				return p[key] || p.image_192 || p.image_72 || p.image_48 || 'https://a.slack-edge.com/80588/img/avatars/ava_0001-72.png';
			},

			senderName(m) {
				if (m.user && this.users[m.user]) return this.userName(m.user);
				if (m.user_profile) return m.user_profile.display_name || m.user_profile.real_name;
				if (m.bot_profile) return m.bot_profile.name;
				return m.username || m.user || 'Unknown';
			},

			senderAvatar(m) {
				if (m.user && this.users[m.user]) return this.avatar(m.user, 72);
				if (m.user_profile && m.user_profile.image_72) return m.user_profile.image_72;
				if (m.bot_profile && m.bot_profile.icons) return m.bot_profile.icons.image_72 || m.bot_profile.icons.image_48;
				if (m.icons) return m.icons.image_72 || m.icons.image_48 || m.icons.image_36;
				return this.avatar(m.user, 72);
			},

			senderStatus(m) {
				const u = m.user && this.users[m.user];
				const emoji = u && u.profile && u.profile.status_emoji;
				return emoji ? this.emojiHtml(emoji) : '';
			},

			localTime(tz) {
				try {
					return new Date().toLocaleTimeString([], { hour: 'numeric', minute: '2-digit', timeZone: tz });
				} catch (e) {
					return '';
				}
			},

			clock(ts) {
				return tsDate(ts).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' });
			},

			clockShort(ts) {
				return this.clock(ts).replace(/\s?[AP]M$/i, '');
			},

			fullTime(ts) {
				const d = tsDate(ts);
				return `${d.toLocaleDateString([], { month: 'short', day: 'numeric' })} at ${this.clock(ts)}`;
			},

			dayLabel(ts) {
				const d = tsDate(ts);
				const now = new Date();
				const yesterday = new Date(now.getTime() - 86400000);
				if (sameDay(d, now)) return 'Today';
				if (sameDay(d, yesterday)) return 'Yesterday';
				const weekday = d.toLocaleDateString([], { weekday: 'long' });
				const month = d.toLocaleDateString([], { month: 'long' });
				const year = d.getFullYear() !== now.getFullYear() ? `, ${d.getFullYear()}` : '';
				return `${weekday}, ${month} ${ordinal(d.getDate())}${year}`;
			},

			ago(ts) {
				const seconds = Date.now() / 1000 - parseFloat(ts);
				if (seconds < 60) return 'just now';
				if (seconds < 3600) return `${Math.floor(seconds / 60)} minutes ago`;
				if (seconds < 86400) return `${Math.floor(seconds / 3600)} hours ago`;
				return this.dayLabel(ts).toLowerCase() === 'yesterday' ? 'yesterday' : `${Math.floor(seconds / 86400)} days ago`;
			},

			newDay(list, i) {
				return i === 0 || !sameDay(tsDate(list[i - 1].ts), tsDate(list[i].ts));
			},

			compact(list, i) {
				if (i === 0) return false;
				const a = list[i - 1], b = list[i];
				if (this.newDay(list, i) || this.unreadMark === b.ts) return false;
				if (!b.user || a.user !== b.user || a.subtype || b.subtype) return false;
				if (a.reply_count && !b.thread_ts) return false;
				return parseFloat(b.ts) - parseFloat(a.ts) < GROUP_SECONDS;
			},

			isImage(f) {
				return /^image\//.test(f.mimetype || '') && (f.thumb_360 || f.thumb_480 || f.url_private);
			},

			fileUrl(url) {
				if (!url) return '#';
				if (!/^https:\/\/files\.slack\.com\//.test(url)) return safeUrl(url);
				return `/api/slack-app/${encodeURIComponent(this.ws)}/file?url=${encodeURIComponent(url)}`;
			},

			safeUrl(url) {
				return safeUrl(url);
			},

			emojiHtml(code) {
				const name = String(code || '').replace(/^:|:$/g, '');
				if (!name) return '';
				const [base, tone] = name.split('::');
				let custom = own(this.customEmoji, base);
				for (let hops = 0; custom && custom.startsWith('alias:') && hops < 5; hops++) {
					const target = custom.slice(6);
					custom = own(this.customEmoji, target) || (own(EMOJI, target) ? 'std:' + target : '');
				}
				if (custom && custom.startsWith('std:')) return this.emojiHtml(`:${custom.slice(4)}:`);
				if (custom) return `<img class="sk-emoji" src="${esc(custom)}" alt=":${esc(name)}:" title=":${esc(name)}:">`;
				const hex = own(EMOJI, base);
				if (!hex) return `:${esc(name)}:`;
				const toneHex = tone && SKIN_TONES[(tone.match(/skin-tone-(\d)/) || [])[1]];
				const ch = hexToChar(hex) + (toneHex ? String.fromCodePoint(parseInt(toneHex, 16)) : '');
				return `<span class="sk-emoji-ch" title=":${esc(name)}:">${ch}</span>`;
			},

			renderMessage(m) {
				const sub = m.subtype;
				let html = '';
				if (sub === 'channel_join') html = `<span class="sk-muted">has joined the channel</span>`;
				else if (sub === 'channel_leave') html = `<span class="sk-muted">has left the channel</span>`;
				else {
					const rich = (m.blocks || []).filter(b => b.type === 'rich_text');
					html = rich.length ? rich.map(b => this.renderRich(b.elements || [])).join('') : this.renderBlocksOrText(m);
				}
				if (m.edited) html += ` <span class="sk-edited">(edited)</span>`;
				return html;
			},

			renderBlocksOrText(m) {
				const parts = [];
				if (m.text) parts.push(this.renderText(m.text));
				if (!m.text) {
					for (const b of m.blocks || []) {
						if (b.type === 'section' && b.text) parts.push(this.renderText(b.text.text));
						if (b.type === 'header' && b.text) parts.push(`<b>${esc(b.text.text)}</b>`);
						if (b.type === 'context') parts.push(`<span class="sk-muted">${(b.elements || []).map(e => e.text ? this.renderText(e.text) : '').join(' ')}</span>`);
					}
				}
				return parts.join('<br>');
			},

			renderRich(elements) {
				return elements.map(el => {
					if (el.type === 'rich_text_section') return `<span>${this.renderInline(el.elements || [])}</span>`;
					if (el.type === 'rich_text_preformatted') return `<pre class="sk-pre">${this.renderInline(el.elements || [], true)}</pre>`;
					if (el.type === 'rich_text_quote') return `<blockquote class="sk-quote">${this.renderInline(el.elements || [])}</blockquote>`;
					if (el.type === 'rich_text_list') {
						const tag = el.style === 'ordered' ? 'ol' : 'ul';
						const items = (el.elements || []).map(item => `<li>${this.renderInline(item.elements || [])}</li>`).join('');
						return `<${tag} class="sk-list-${tag}" style="margin-left:${(el.indent || 0) * 22}px">${items}</${tag}>`;
					}
					return '';
				}).join('');
			},

			renderInline(elements, plain) {
				return elements.map(e => {
					let out = '';
					if (e.type === 'text') out = esc(e.text).replace(/\n/g, '<br>');
					else if (e.type === 'link') out = `<a href="${esc(safeUrl(e.url))}" target="_blank" rel="noopener">${esc(e.text || e.url)}</a>`;
					else if (e.type === 'user') out = this.mentionHtml(e.user_id);
					else if (e.type === 'usergroup') out = `<span class="sk-mention">@${esc(e.usergroup_id)}</span>`;
					else if (e.type === 'channel') out = this.channelHtml(e.channel_id);
					else if (e.type === 'broadcast') out = `<span class="sk-mention sk-here">@${esc(e.range)}</span>`;
					else if (e.type === 'emoji') out = e.unicode && !own(this.customEmoji, e.name)
						? `<span class="sk-emoji-ch" title=":${esc(e.name)}:">${hexToChar(e.unicode)}</span>`
						: this.emojiHtml(`:${e.name}${e.skin_tone ? '::skin-tone-' + e.skin_tone : ''}:`);
					else if (e.type === 'date') out = esc(e.fallback || '');
					else if (e.type === 'color') out = esc(e.value || '');
					const s = e.style || {};
					if (!plain) {
						if (s.code) out = `<code>${out}</code>`;
						if (s.bold) out = `<b>${out}</b>`;
						if (s.italic) out = `<i>${out}</i>`;
						if (s.strike) out = `<s>${out}</s>`;
					}
					return out;
				}).join('');
			},

			mentionHtml(id) {
				const mine = this.me && id === this.me.id ? ' sk-mention-me' : '';
				return `<span class="sk-mention${mine}" data-user="${esc(id)}">@${esc(this.userName(id))}</span>`;
			},

			channelHtml(id, label) {
				const c = this.convs.find(x => x.id === id);
				return `<span class="sk-chlink" data-channel="${esc(id)}">#${esc(c ? c.name : (label || id))}</span>`;
			},

			renderText(text) {
				const tokens = [];
				const hold = html => `\u0000${tokens.push(html) - 1}\u0000`;
				let s = String(text || '');
				s = s.replace(/```([\s\S]*?)```/g, (_, code) => hold(`<pre class="sk-pre">${esc(unescapeSlack(code))}</pre>`));
				s = s.replace(/`([^`\n]+)`/g, (_, code) => hold(`<code>${esc(unescapeSlack(code))}</code>`));
				s = s.replace(/<([^>\n]+)>/g, (_, inner) => {
					const [target, label] = inner.split('|');
					if (target.startsWith('@')) return hold(this.mentionHtml(target.slice(1)));
					if (target.startsWith('#')) return hold(this.channelHtml(target.slice(1), label));
					if (target.startsWith('!subteam^')) return hold(`<span class="sk-mention">${esc(label || '@group')}</span>`);
					if (target.startsWith('!date^')) return hold(esc(label || ''));
					if (target.startsWith('!')) return hold(`<span class="sk-mention sk-here">@${esc(target.slice(1))}</span>`);
					const url = unescapeSlack(target);
					return hold(`<a href="${esc(safeUrl(url))}" target="_blank" rel="noopener">${esc(unescapeSlack(label || target))}</a>`);
				});
				s = esc(unescapeSlack(s));
				s = s.replace(/(^|[\s(])\*([^*\n]+)\*(?=$|[\s.,!?:;)])/g, '$1<b>$2</b>');
				s = s.replace(/(^|[\s(])_([^_\n]+)_(?=$|[\s.,!?:;)])/g, '$1<i>$2</i>');
				s = s.replace(/(^|[\s(])~([^~\n]+)~(?=$|[\s.,!?:;)])/g, '$1<s>$2</s>');
				s = s.replace(/:([a-z0-9_+'-]+(?:::skin-tone-\d)?):/gi, (all, name) => (own(EMOJI, name.split('::')[0]) || own(this.customEmoji, name.split('::')[0])) ? this.emojiHtml(`:${name}:`) : all);
				s = s.split('\n').map(line => line.startsWith('&gt; ') || line === '&gt;' ? `<blockquote class="sk-quote">${line.replace(/^&gt; ?/, '')}</blockquote>` : line).join('\n');
				s = s.replace(/\n/g, '<br>').replace(/<\/blockquote><br>/g, '</blockquote>');
				return s.replace(/\u0000(\d+)\u0000/g, (_, i) => tokens[+i]);
			},

			onDocClick(e) {
				const user = e.target.closest && e.target.closest('[data-user]');
				if (user) return this.openProfile(user.dataset.user);
				const ch = e.target.closest && e.target.closest('[data-channel]');
				if (ch) return this.openChannel(ch.dataset.channel);
			},
		},
		async mounted() {
			try {
				const r = await fetch(EMOJI_URL);
				const byCode = await r.json();
				const names = {};
				for (const [hex, list] of Object.entries(byCode)) {
					for (const name of [].concat(list)) if (!(name in names)) names[name] = hex;
				}
				EMOJI = names;
			} catch (e) {
				this.say('Emoji names did not load.');
			}
			document.addEventListener('click', this.onDocClick);
			document.addEventListener('keydown', e => {
				if (e.key !== 'Escape') return;
				if (this.modal) this.modal = '';
				else if (this.menu) this.menu = '';
				else if (this.pane) this.pane = '';
			});
			window.addEventListener('popstate', () => {
				const route = this.routeFromHash();
				if (route.ws) this.openWorkspace(route.ws, route.channel, route.thread);
			});
			await this.loadWorkspaces();
			const route = this.routeFromHash();
			const stored = this.storeGet('sk-ws');
			const pick = [route.ws, stored].find(w => w && this.workspaces.some(x => x.workspace === w))
				|| (this.workspaces.find(w => w.signed_in) || this.workspaces[0] || {}).workspace;
			if (!pick) { this.signedIn = false; this.loadError = 'This frshty instance has no Slack workspace.'; return; }
			await this.openWorkspace(pick, route.ws === pick ? route.channel : '', route.ws === pick ? route.thread : '');
			setInterval(() => { this.refreshChannel(); this.refreshThread(false); }, POLL_MS);
			setInterval(() => {
				if (!this.signedIn || document.hidden) return;
				this.loadCounts();
				if (this.view === 'threads') this.loadThreads();
			}, COUNTS_MS);
		},
	});
	app.component('message-row', MessageRow);
	app.component('composer', Composer);
	app.mount('#app');
})();
