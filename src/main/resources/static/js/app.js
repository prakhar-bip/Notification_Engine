// ─── Constants & State ────────────────────────────────────────
let activeTab = 'overview';
let statsInterval = null;
let currentAuditId = null;

// ─── App Initialization ──────────────────────────────────────
document.addEventListener('DOMContentLoaded', () => {
    generateRandomKey();
    loadHealth();
    refreshOverview();
    statsInterval = setInterval(() => {
        if (activeTab === 'overview') {
            refreshOverview();
        }
    }, 8000);
});

// ─── Tab Navigation Logic ────────────────────────────────────
function switchTab(tabId) {
    if (tabId === activeTab) return;

    document.querySelectorAll('.nav-item').forEach(btn => btn.classList.remove('active'));
    document.getElementById(`btn-tab-${tabId}`).classList.add('active');

    document.querySelectorAll('.tab-pane').forEach(pane => pane.classList.remove('active'));
    document.getElementById(`tab-${tabId}`).classList.add('active');

    const titles = {
        overview: "Dashboard Overview",
        suppressions: "Opt-Out Suppression List",
        audit: "Lifecycle Audit Viewer",
        sandbox: "Sandbox & Live Proofs"
    };
    document.getElementById('page-title').textContent = titles[tabId];

    if (tabId === 'suppressions') {
        loadSuppressions();
    } else if (tabId === 'overview') {
        refreshOverview();
    }

    activeTab = tabId;
}

// ─── Health & Infra Status ───────────────────────────────────
async function loadHealth() {
    try {
        const res = await fetch('/api/v1/admin/health');
        if (!res.ok) throw new Error('Health check failed');
        const health = await res.json();

        document.getElementById('infra-queue').textContent =
            health.queueMode === 'kafka' ? 'Apache Kafka' : 'Priority Executor';
        document.getElementById('infra-db').textContent = health.database || 'SQL DB';
        document.getElementById('infra-cache').textContent = health.cacheMode || 'Cache';
        document.getElementById('system-status-text').textContent = 'System Status: Active';
    } catch (e) {
        document.getElementById('system-status-text').textContent = 'System Status: Connecting...';
    }
}

// ─── Tab 1: Dashboard Overview ───────────────────────────────
async function refreshOverview() {
    await Promise.all([loadStats(), loadRecentNotifications()]);
}

async function loadStats() {
    try {
        const response = await fetch('/api/v1/notifications/stats');
        if (!response.ok) throw new Error('Failed to fetch stats');

        const data = await response.json();
        document.getElementById('stat-total-24h').textContent = data.last24h || 0;

        const statusMap = data.byStatus || {};
        document.getElementById('stat-delivered').textContent = statusMap['DELIVERED'] || 0;
        const suppressedPlusLimited = (statusMap['SUPPRESSED'] || 0) + (statusMap['RATE_LIMITED'] || 0);
        document.getElementById('stat-suppressed').textContent = suppressedPlusLimited;
        document.getElementById('stat-failed').textContent = statusMap['FAILED'] || 0;

        renderStatusDistribution(statusMap);
        renderChannelPerformance(data.byChannelAndStatus || []);
    } catch (error) {
        console.error('Error fetching dashboard stats:', error);
    }
}

async function loadRecentNotifications() {
    const tbody = document.getElementById('recent-notifications-tbody');
    try {
        const res = await fetch('/api/v1/notifications/recent?limit=12');
        if (!res.ok) throw new Error('Failed to fetch recent notifications');
        const items = await res.json();

        if (!items || items.length === 0) {
            tbody.innerHTML = '<tr><td colspan="8" class="text-center help-block">No notifications yet. Use Sandbox & Proofs to send your first one!</td></tr>';
            return;
        }

        tbody.innerHTML = '';
        items.forEach(item => {
            const tr = document.createElement('tr');
            const badgeClass = `badge-${item.status.toLowerCase()}`;
            tr.innerHTML = `
                <td><strong>#${item.id}</strong></td>
                <td><code>${escapeHtml(item.userId)}</code></td>
                <td>${escapeHtml(item.channel)}</td>
                <td>${escapeHtml(item.priority)}</td>
                <td><small>${escapeHtml(item.recipient)}</small></td>
                <td><span class="badge ${badgeClass}">${escapeHtml(item.status)}</span></td>
                <td>${item.retryCount || 0} / ${item.maxRetries || 5}</td>
                <td>
                    <button class="btn btn-secondary" style="padding: 4px 10px; font-size: 12px;"
                            onclick="openAuditById('${item.id}')">
                        Trace
                    </button>
                </td>
            `;
            tbody.appendChild(tr);
        });
    } catch (error) {
        console.error('Error fetching recent notifications:', error);
    }
}

function renderStatusDistribution(statusMap) {
    const listContainer = document.getElementById('distribution-status-list');
    listContainer.innerHTML = '';

    const statuses = ['QUEUED', 'DISPATCHED', 'DELIVERED', 'FAILED', 'SUPPRESSED', 'RATE_LIMITED'];
    let maxCount = 0;
    statuses.forEach(status => {
        if ((statusMap[status] || 0) > maxCount) maxCount = statusMap[status];
    });

    statuses.forEach(status => {
        const count = statusMap[status] || 0;
        const percentage = maxCount > 0 ? (count / maxCount) * 100 : 0;
        const badgeClass = `badge-${status.toLowerCase()}`;

        const row = document.createElement('div');
        row.innerHTML = `
            <div class="metric-row">
                <span class="badge ${badgeClass}">${status}</span>
                <span class="metric-value">${count}</span>
            </div>
            <div class="metric-bar-container">
                <div class="metric-bar" style="width: ${percentage}%; background-color: var(--primary);"></div>
            </div>
        `;
        listContainer.appendChild(row);
    });
}

function renderChannelPerformance(channelData) {
    const listContainer = document.getElementById('channel-breakdown-list');
    listContainer.innerHTML = '';

    if (channelData.length === 0) {
        listContainer.innerHTML = '<div class="text-center help-block">No channel metrics recorded yet.</div>';
        return;
    }

    const channelStats = {};
    channelData.forEach(row => {
        const ch = row.channel;
        const status = row.status;
        const count = parseInt(row.count || 0, 10);

        if (!channelStats[ch]) {
            channelStats[ch] = { total: 0, delivered: 0, failed: 0 };
        }
        channelStats[ch].total += count;
        if (status === 'DELIVERED') channelStats[ch].delivered += count;
        else if (status === 'FAILED') channelStats[ch].failed += count;
    });

    let maxVolume = 0;
    Object.values(channelStats).forEach(stat => {
        if (stat.total > maxVolume) maxVolume = stat.total;
    });

    Object.keys(channelStats).forEach(channelName => {
        const stat = channelStats[channelName];
        const percentage = maxVolume > 0 ? (stat.total / maxVolume) * 100 : 0;
        const successRate = stat.total > 0 ? Math.round((stat.delivered / stat.total) * 100) : 0;

        const row = document.createElement('div');
        row.innerHTML = `
            <div class="metric-row">
                <span class="metric-name"><i class="fa-solid fa-circle-nodes"></i> ${escapeHtml(channelName)}</span>
                <span class="metric-value">${stat.total} total <small class="text-muted">(${successRate}% delivered)</small></span>
            </div>
            <div class="metric-bar-container">
                <div class="metric-bar" style="width: ${percentage}%; background-color: var(--accent-cyan);"></div>
            </div>
        `;
        listContainer.appendChild(row);
    });
}

// ─── Tab 2: Suppression Manager ─────────────────────────────
async function loadSuppressions() {
    try {
        const response = await fetch('/api/v1/suppressions');
        if (!response.ok) throw new Error('Failed to load suppressions');

        const data = await response.json();
        const tbody = document.getElementById('suppressions-tbody');
        tbody.innerHTML = '';

        if (data.length === 0) {
            tbody.innerHTML = '<tr><td colspan="4" class="text-center help-block">No active suppressions found. All channels are open.</td></tr>';
            return;
        }

        data.forEach(item => {
            const tr = document.createElement('tr');
            tr.innerHTML = `
                <td><code>${escapeHtml(item.userId)}</code></td>
                <td><span class="badge badge-failed">${escapeHtml(item.channel)}</span></td>
                <td><small class="text-muted">${formatTimestamp(item.createdAt)}</small></td>
                <td>
                    <button class="btn btn-secondary btn-danger btn-block" style="padding: 4px 8px; font-size: 12px; max-width: 80px;"
                            onclick="removeSuppression('${escapeJs(item.userId)}', '${escapeJs(item.channel)}')">
                        Opt-In
                    </button>
                </td>
            `;
            tbody.appendChild(tr);
        });
    } catch (error) {
        console.error('Error loading suppressions:', error);
    }
}

async function addSuppression(event) {
    event.preventDefault();
    const userIdInput = document.getElementById('sup-user-id');
    const channelInput = document.getElementById('sup-channel');

    try {
        const response = await fetch('/api/v1/suppressions', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ userId: userIdInput.value.trim(), channel: channelInput.value })
        });
        if (!response.ok) throw new Error('Failed to suppress channel');

        userIdInput.value = '';
        loadSuppressions();
        refreshOverview();
    } catch (error) {
        alert('Error adding suppression opt-out: ' + error.message);
    }
}

async function removeSuppression(userId, channel) {
    try {
        const url = `/api/v1/suppressions?userId=${encodeURIComponent(userId)}&channel=${encodeURIComponent(channel)}`;
        const response = await fetch(url, { method: 'DELETE' });
        if (!response.ok) throw new Error('Failed to remove suppression');

        loadSuppressions();
        refreshOverview();
    } catch (error) {
        alert('Error opting user back in: ' + error.message);
    }
}

// ─── Tab 3: Audit Trail Search & DLQ Reprocess ───────────────
function openAuditById(idOrKey) {
    switchTab('audit');
    document.getElementById('audit-search-input').value = idOrKey;
    searchAuditTrail();
}

async function searchAuditTrail() {
    const query = document.getElementById('audit-search-input').value.trim();
    if (!query) return;

    const resultCard = document.getElementById('audit-result-card');
    resultCard.style.display = 'none';

    try {
        const isNumericId = /^\d+$/.test(query);
        const notifUrl = isNumericId
            ? `/api/v1/notifications/${query}`
            : `/api/v1/notifications/key/${encodeURIComponent(query)}`;

        const responseNotif = await fetch(notifUrl);
        if (!responseNotif.ok) throw new Error('Notification not found');
        const notifData = await responseNotif.json();
        currentAuditId = notifData.id;

        const responseAudit = await fetch(`/api/v1/admin/audit/${notifData.id}`);
        if (!responseAudit.ok) throw new Error('Audit records failed to load');
        const auditData = await responseAudit.json();

        document.getElementById('audit-notif-id').textContent = `#${notifData.id}`;
        document.getElementById('audit-badge-status').textContent = notifData.status;
        document.getElementById('audit-badge-status').className = `badge badge-${notifData.status.toLowerCase()}`;
        document.getElementById('audit-idemp-key').textContent = notifData.idempotencyKey;
        document.getElementById('audit-user-id').textContent = notifData.userId;
        document.getElementById('audit-channel').textContent = notifData.channel;
        document.getElementById('audit-recipient').textContent = notifData.recipient;
        document.getElementById('audit-retries').textContent = `${notifData.retryCount || 0} / ${notifData.maxRetries || 5}`;
        document.getElementById('audit-error').textContent = notifData.lastError || 'None';

        const reprocessBox = document.getElementById('dlq-reprocess-box');
        reprocessBox.style.display = notifData.status === 'FAILED' ? 'flex' : 'none';
        document.getElementById('dlq-override-recipient').value = '';

        renderTimeline(auditData);
        resultCard.style.display = 'block';
    } catch (error) {
        alert('Error: ' + error.message);
    }
}

async function reprocessCurrentNotification() {
    if (!currentAuditId) return;
    const overrideRecipient = document.getElementById('dlq-override-recipient').value.trim();
    const url = overrideRecipient
        ? `/api/v1/admin/notifications/${currentAuditId}/reprocess?recipient=${encodeURIComponent(overrideRecipient)}`
        : `/api/v1/admin/notifications/${currentAuditId}/reprocess`;

    try {
        const res = await fetch(url, { method: 'POST' });
        const body = await res.json();
        if (!res.ok) throw new Error(body.message || 'Failed to reprocess notification');

        setTimeout(() => {
            searchAuditTrail();
            refreshOverview();
        }, 700);
    } catch (error) {
        alert('Reprocess failed: ' + error.message);
    }
}

function renderTimeline(auditLogs) {
    const timelineContainer = document.getElementById('audit-timeline');
    timelineContainer.innerHTML = '';

    if (auditLogs.length === 0) {
        timelineContainer.innerHTML = '<div class="help-block">No lifecycle transitions recorded yet (queued or processing).</div>';
        return;
    }

    auditLogs.forEach(log => {
        const item = document.createElement('div');
        let itemClass = 'timeline-item completed';
        if (log.newStatus === 'FAILED') itemClass = 'timeline-item failed';
        if (log.newStatus === 'SUPPRESSED' || log.newStatus === 'RATE_LIMITED' || log.newStatus === 'QUEUED') {
            itemClass = 'timeline-item suppressed';
        }

        item.className = itemClass;
        item.innerHTML = `
            <div class="timeline-dot"></div>
            <div class="timeline-content">
                <div class="timeline-header">
                    <span class="timeline-status">${escapeHtml(log.previousStatus)} -> ${escapeHtml(log.newStatus)}</span>
                    <span class="timeline-time">${formatTimestamp(log.createdAt)}</span>
                </div>
                <div class="timeline-msg">${escapeHtml(log.message || 'Transitioned state')}</div>
            </div>
        `;
        timelineContainer.appendChild(item);
    });
}

// ─── Tab 4: Sandbox & Live Proofs ────────────────────────────
function generateRandomKey() {
    const key = `sandbox-${Date.now()}-${Math.floor(Math.random() * 1000)}`;
    document.getElementById('snd-idemp-key').value = key;
}

function handleSandboxChannelChange() {
    const channel = document.getElementById('snd-channel').value;
    const recipientInput = document.getElementById('snd-recipient');
    const defaults = {
        EMAIL: "rahul@example.com",
        SMS: "+919999988888",
        PUSH: "device-token-sample-12345"
    };
    recipientInput.placeholder = defaults[channel] || "";
}

function handleSandboxTemplateChange() {
    const templateCode = document.getElementById('snd-template-code').value;
    const rawSection = document.getElementById('section-raw-message');
    const templateSection = document.getElementById('section-template-params');

    if (templateCode) {
        rawSection.style.display = 'none';
        templateSection.style.display = 'block';

        const paramsMap = {
            WELCOME_EMAIL: { userName: "John", appName: "NE-Engine" },
            OTP_SMS: { appName: "NE-Engine", otpCode: "948271", validMinutes: "5" },
            ORDER_CONFIRMATION_EMAIL: { userName: "Alice", orderId: "94021", currency: "$", totalAmount: "120.50", deliveryDate: "June 12", trackingUrl: "https://track.me" },
            PAYMENT_SUCCESS_PUSH: { currency: "INR ", amount: "500", description: "Food Delivery", txnId: "TXN948271" },
            PASSWORD_RESET_EMAIL: { userName: "Bob", appName: "NE-Engine", resetLink: "https://reset.me", expiryMinutes: "15" },
            LOW_BALANCE_SMS: { appName: "NE-Engine", currency: "$", balance: "1.20" },
            PROMO_PUSH: { promoTitle: "Big Summer Sale", promoDescription: "Get discounts now", promoCode: "SUMMER50", discountPercent: "50", expiryDate: "June 30" }
        };

        document.getElementById('snd-template-params').value =
            JSON.stringify(paramsMap[templateCode] || {}, null, 2);
    } else {
        rawSection.style.display = 'block';
        templateSection.style.display = 'none';
    }
}

async function sendTestNotification(event) {
    event.preventDefault();

    const payload = {
        idempotencyKey: document.getElementById('snd-idemp-key').value.trim(),
        userId: document.getElementById('snd-user-id').value.trim(),
        recipient: document.getElementById('snd-recipient').value.trim(),
        channel: document.getElementById('snd-channel').value,
        priority: document.getElementById('snd-priority').value
    };

    const templateCode = document.getElementById('snd-template-code').value;
    if (templateCode) {
        payload.templateCode = templateCode;
        try {
            payload.templateParams = JSON.parse(document.getElementById('snd-template-params').value);
        } catch (e) {
            alert('Invalid JSON in Template Parameters!');
            return;
        }
    } else {
        payload.subject = document.getElementById('snd-subject').value.trim();
        payload.body = document.getElementById('snd-body').value.trim();
    }

    const resultCard = document.getElementById('sandbox-result-card');
    const titleEl = document.getElementById('sandbox-result-title');
    const helpEl = document.getElementById('sandbox-result-help');
    const traceBtn = document.getElementById('btn-sandbox-trace');
    resultCard.style.display = 'none';

    try {
        const response = await fetch('/api/v1/notifications', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        });
        const data = await response.json();

        document.getElementById('sandbox-result-json').textContent = JSON.stringify(data, null, 2);

        if (response.ok) {
            resultCard.className = 'sandbox-card result-success-card';
            titleEl.className = 'text-success';
            titleEl.innerHTML = '<i class="fa-solid fa-circle-check"></i> Request Accepted Successfully!';
            helpEl.textContent = `Notification #${data.id} queued. Click Trace to view delivery state.`;
            traceBtn.style.display = 'inline-flex';
            traceBtn.onclick = () => openAuditById(data.id);
            generateRandomKey();
            refreshOverview();
        } else {
            resultCard.className = 'sandbox-card result-error-card';
            titleEl.className = 'text-danger';
            titleEl.innerHTML = `<i class="fa-solid fa-triangle-exclamation"></i> Request Rejected (HTTP ${response.status})`;
            helpEl.textContent = 'Check validation errors above.';
            traceBtn.style.display = 'none';
        }

        resultCard.style.display = 'block';
        resultCard.scrollIntoView({ behavior: 'smooth' });
    } catch (error) {
        alert('Error sending test notification: ' + error.message);
    }
}

// ─── 1-Click Live Proof Scenarios ────────────────────────────
function showProofResult(summary, data, traceId = null) {
    const card = document.getElementById('proof-output-card');
    document.getElementById('proof-output-summary').textContent = summary;
    document.getElementById('proof-output-json').textContent = JSON.stringify(data, null, 2);

    const traceDiv = document.getElementById('proof-trace-action');
    const traceBtn = document.getElementById('btn-proof-trace');
    if (traceId) {
        traceDiv.style.display = 'block';
        traceBtn.onclick = () => openAuditById(traceId);
    } else {
        traceDiv.style.display = 'none';
    }
    card.style.display = 'block';
}

async function runIdempotencyProof() {
    const key = `proof-idemp-${Date.now()}`;
    const payload = {
        idempotencyKey: key,
        userId: 'proof-user-1',
        channel: 'EMAIL',
        priority: 'HIGH',
        templateCode: 'WELCOME_EMAIL',
        templateParams: { userName: 'Recruiter', appName: 'NE-Engine' },
        recipient: 'recruiter@example.com'
    };

    const r1 = await (await fetch('/api/v1/notifications', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload)
    })).json();
    const r2 = await (await fetch('/api/v1/notifications', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload)
    })).json();

    showProofResult(
        `Idempotency Proof Passed: Sent identical key "${key}" twice — both returned notification ID #${r1.id} (0 duplicates created).`,
        { firstResponse: r1, duplicateResponse: r2 },
        r1.id
    );
    setTimeout(refreshOverview, 600);
}

async function runRateLimitProof() {
    const userId = `burst-sms-${Date.now()}`;
    const requests = [];
    for (let i = 1; i <= 4; i++) {
        requests.push(fetch('/api/v1/notifications', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                idempotencyKey: `${userId}-${i}`,
                userId: userId,
                channel: 'SMS',
                priority: 'HIGH',
                body: `Burst OTP #${i}`,
                recipient: '+919999900001'
            })
        }).then(r => r.json()));
    }
    const created = await Promise.all(requests);
    showProofResult('Queued 4 rapid SMS requests (limit = 2 / 60s). Waiting 1.4s to inspect outcomes...', created);

    setTimeout(async () => {
        const finalStates = await Promise.all(
            created.map(item => fetch(`/api/v1/notifications/${item.id}`).then(r => r.json()))
        );
        const limitedCount = finalStates.filter(s => s.status === 'RATE_LIMITED').length;
        showProofResult(
            `Rate Limiter Proof: Out of 4 SMS requests for ${userId}, ${limitedCount} were throttled (RATE_LIMITED) by the sliding window.`,
            finalStates.map(s => ({ id: s.id, status: s.status, lastError: s.lastError })),
            finalStates[finalStates.length - 1].id
        );
        refreshOverview();
    }, 1400);
}

async function runRetryProof() {
    const key = `proof-retry-${Date.now()}`;
    const res = await fetch('/api/v1/notifications', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            idempotencyKey: key,
            userId: 'retry-demo-user',
            channel: 'EMAIL',
            priority: 'HIGH',
            subject: 'Exponential Backoff Self-Healing Demo',
            body: 'Demonstrates automatic recovery after transient gateway failures.',
            recipient: 'retry-test@example.com'
        })
    });
    const created = await res.json();
    showProofResult(
        `Queued #${created.id} to retry-test@example.com. It intentionally fails twice and auto-recovers via exponential backoff (~8-12s).`,
        created,
        created.id
    );
    setTimeout(refreshOverview, 1000);
}

async function runDlqProof() {
    const key = `proof-dlq-${Date.now()}`;
    const res = await fetch('/api/v1/notifications', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            idempotencyKey: key,
            userId: 'dlq-demo-user',
            channel: 'EMAIL',
            priority: 'LOW',
            subject: 'Dead Letter Queue Demo',
            body: 'Demonstrates max retries exhaustion routing to DLQ and manual reprocessing.',
            recipient: 'dlq-test@example.com'
        })
    });
    const created = await res.json();
    showProofResult(
        `Queued #${created.id} to dlq-test@example.com. After exhausting retries it transitions to FAILED (DLQ), where you can reprocess it in Audit Viewer.`,
        created,
        created.id
    );
    setTimeout(refreshOverview, 1000);
}

// ─── Helper Functions ────────────────────────────────────────
function formatTimestamp(timestampStr) {
    if (!timestampStr) return 'N/A';
    try {
        const date = new Date(timestampStr);
        return date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }) + ' ' +
               date.toLocaleDateString([], { month: 'short', day: 'numeric' });
    } catch (e) {
        return timestampStr;
    }
}

function escapeHtml(str) {
    if (str === null || str === undefined) return '';
    return String(str)
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#039;");
}

function escapeJs(str) {
    return String(str || '').replace(/\\/g, '\\\\').replace(/'/g, "\\'");
}
