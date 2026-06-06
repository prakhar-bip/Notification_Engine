// ─── Constants & State ────────────────────────────────────────
let activeTab = 'overview';
let statsInterval = null;

// ─── App Initialization ──────────────────────────────────────
document.addEventListener('DOMContentLoaded', () => {
    // Generate initial random idempotency key for sandbox tester
    generateRandomKey();
    
    // Load initial stats and start polling (every 8 seconds)
    loadStats();
    statsInterval = setInterval(loadStats, 8000);
});

// ─── Tab Navigation Logic ────────────────────────────────────
function switchTab(tabId) {
    if (tabId === activeTab) return;

    // Toggle nav active state
    document.querySelectorAll('.nav-item').forEach(btn => btn.classList.remove('active'));
    document.getElementById(`btn-tab-${tabId}`).classList.add('active');

    // Toggle tab panes active state
    document.querySelectorAll('.tab-pane').forEach(pane => pane.classList.remove('active'));
    document.getElementById(`tab-${tabId}`).classList.add('active');

    // Update page title
    const titles = {
        overview: "Dashboard Overview",
        suppressions: "Opt-Out Suppression List",
        audit: "Lifecycle Audit Viewer",
        sandbox: "Sandbox API Tester"
    };
    document.getElementById('page-title').textContent = titles[tabId];

    // Trigger tab-specific loads
    if (tabId === 'suppressions') {
        loadSuppressions();
    } else if (tabId === 'overview') {
        loadStats();
    }

    activeTab = tabId;
}

// ─── Tab 1: Dashboard Stats ──────────────────────────────────
async function loadStats() {
    try {
        const response = await fetch('/api/v1/notifications/stats');
        if (!response.ok) throw new Error('Failed to fetch stats');
        
        const data = await response.json();
        
        // Render 24h count
        document.getElementById('stat-total-24h').textContent = data.last24h || 0;

        // Render card counters from byStatus
        const statusMap = data.byStatus || {};
        document.getElementById('stat-delivered').textContent = statusMap['DELIVERED'] || 0;
        document.getElementById('stat-suppressed').textContent = statusMap['SUPPRESSED'] || 0;
        document.getElementById('stat-failed').textContent = statusMap['FAILED'] || 0;

        // Render status list (Delivery States)
        renderStatusDistribution(statusMap);

        // Render channel metrics
        renderChannelPerformance(data.byChannelAndStatus || []);

    } catch (error) {
        console.error('Error fetching dashboard stats:', error);
    }
}

function renderStatusDistribution(statusMap) {
    const listContainer = document.getElementById('distribution-status-list');
    listContainer.innerHTML = '';

    const statuses = ['QUEUED', 'DISPATCHED', 'DELIVERED', 'FAILED', 'SUPPRESSED', 'RATE_LIMITED'];
    
    // Find maximum count for scaling bars
    let maxCount = 0;
    statuses.forEach(status => {
        if ((statusMap[status] || 0) > maxCount) {
            maxCount = statusMap[status];
        }
    });

    statuses.forEach(status => {
        const count = statusMap[status] || 0;
        const percentage = maxCount > 0 ? (count / maxCount) * 100 : 0;
        
        // Status Badge Style Mapping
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

    // Group by channel and aggregate counts
    const channelStats = {};
    channelData.forEach(row => {
        const ch = row.channel;
        const status = row.status;
        const count = parseInt(row.count || 0);

        if (!channelStats[ch]) {
            channelStats[ch] = { total: 0, delivered: 0, failed: 0 };
        }
        channelStats[ch].total += count;
        if (status === 'DELIVERED') {
            channelStats[ch].delivered += count;
        } else if (status === 'FAILED') {
            channelStats[ch].failed += count;
        }
    });

    // Determine max volume for scaling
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
                <span class="metric-name"><i class="fa-solid fa-circle-nodes"></i> ${channelName}</span>
                <span class="metric-value">${stat.total} total <small class="text-muted">(${successRate}% success)</small></span>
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
            tbody.innerHTML = `<tr><td colspan="4" class="text-center help-block">No active suppressions found. All channels are open.</td></tr>`;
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
                            onclick="removeSuppression('${escapeHtml(item.userId)}', '${escapeHtml(item.channel)}')">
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

    const payload = {
        userId: userIdInput.value.trim(),
        channel: channelInput.value
    };

    try {
        const response = await fetch('/api/v1/suppressions', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        });

        if (!response.ok) throw new Error('Failed to suppress channel');

        userIdInput.value = '';
        loadSuppressions();
        loadStats(); // Refresh suppression stat count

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
        loadStats(); // Refresh suppression stat count

    } catch (error) {
        alert('Error opting user back in: ' + error.message);
    }
}

// ─── Tab 3: Audit Trail search ──────────────────────────────
async function searchAuditTrail() {
    const searchInput = document.getElementById('audit-search-input');
    const id = searchInput.value.trim();
    if (!id) return;

    const resultCard = document.getElementById('audit-result-card');
    resultCard.style.display = 'none';

    try {
        // Fetch Metadata details
        const responseNotif = await fetch(`/api/v1/notifications/${id}`);
        if (!responseNotif.ok) throw new Error('Notification ID not found');
        const notifData = await responseNotif.json();

        // Fetch Audit timeline transitions
        const responseAudit = await fetch(`/api/v1/admin/audit/${id}`);
        if (!responseAudit.ok) throw new Error('Audit records failed to load');
        const auditData = await responseAudit.json();

        // Bind Metadata
        document.getElementById('audit-badge-status').textContent = notifData.status;
        document.getElementById('audit-badge-status').className = `badge badge-${notifData.status.toLowerCase()}`;
        document.getElementById('audit-idemp-key').textContent = notifData.idempotencyKey;
        document.getElementById('audit-user-id').textContent = notifData.userId;
        document.getElementById('audit-channel').textContent = notifData.channel;
        document.getElementById('audit-recipient').textContent = notifData.recipient;
        document.getElementById('audit-retries').textContent = `${notifData.retryCount} / 5`;
        document.getElementById('audit-error').textContent = notifData.lastError || 'None';

        // Render timeline
        renderTimeline(auditData);

        resultCard.style.display = 'block';

    } catch (error) {
        alert('Error: ' + error.message);
    }
}

function renderTimeline(auditLogs) {
    const timelineContainer = document.getElementById('audit-timeline');
    timelineContainer.innerHTML = '';

    if (auditLogs.length === 0) {
        timelineContainer.innerHTML = '<div class="help-block">No lifecycle transitions recorded yet.</div>';
        return;
    }

    auditLogs.forEach(log => {
        const item = document.createElement('div');
        
        // Determine status completion styling class
        let itemClass = 'timeline-item completed';
        if (log.newStatus === 'FAILED') itemClass = 'timeline-item failed';
        if (log.newStatus === 'SUPPRESSED') itemClass = 'timeline-item suppressed';
        
        item.className = itemClass;
        item.innerHTML = `
            <div class="timeline-dot"></div>
            <div class="timeline-content">
                <div class="timeline-header">
                    <span class="timeline-status">${log.newStatus}</span>
                    <span class="timeline-time">${formatTimestamp(log.createdAt)}</span>
                </div>
                <div class="timeline-msg">${escapeHtml(log.message || 'Transitioned state')}</div>
            </div>
        `;
        timelineContainer.appendChild(item);
    });
}

// ─── Tab 4: Sandbox Tester ──────────────────────────────────
function generateRandomKey() {
    const key = `sandbox-${Date.now()}-${Math.floor(Math.random() * 1000)}`;
    document.getElementById('snd-idemp-key').value = key;
}

function handleSandboxChannelChange() {
    const channel = document.getElementById('snd-channel').value;
    const recipientInput = document.getElementById('snd-recipient');
    
    // Auto-update sample recipient placeholder based on channel select
    const placeholders = {
        EMAIL: "user@example.com",
        SMS: "+919999988888",
        PUSH: "device-token-sample-12345"
    };
    recipientInput.placeholder = placeholders[channel] || "";
}

function handleSandboxTemplateChange() {
    const templateCode = document.getElementById('snd-template-code').value;
    const rawSection = document.getElementById('section-raw-message');
    const templateSection = document.getElementById('section-template-params');

    if (templateCode) {
        rawSection.style.display = 'none';
        templateSection.style.display = 'block';

        // Auto-inject JSON placeholders based on template code
        const paramsMap = {
            WELCOME_EMAIL: { userName: "John", appName: "NE-Engine" },
            OTP_SMS: { appName: "NE-Engine", otpCode: "948271", validMinutes: "5" },
            ORDER_CONFIRMATION_EMAIL: { userName: "Alice", orderId: "94021", currency: "$", totalAmount: "120.50", deliveryDate: "June 12", trackingUrl: "https://track.me" },
            PAYMENT_SUCCESS_PUSH: { currency: "₹", amount: "500", description: "Food Delivery", txnId: "TXN948271" },
            PASSWORD_RESET_EMAIL: { userName: "Bob", appName: "NE-Engine", resetLink: "https://reset.me", expiryMinutes: "15" },
            LOW_BALANCE_SMS: { appName: "NE-Engine", currency: "$", balance: "1.20" },
            PROMO_PUSH: { promoTitle: "Big Summer Sale", promoDescription: "Get discounts now", promoCode: "SUMMER50", discountPercent: "50", expiryDate: "June 30" }
        };

        const initialJson = JSON.stringify(paramsMap[templateCode] || {}, null, 2);
        document.getElementById('snd-template-params').value = initialJson;

    } else {
        rawSection.style.display = 'block';
        templateSection.style.display = 'none';
    }
}

async function sendTestNotification(event) {
    event.preventDefault();

    const idempKey = document.getElementById('snd-idemp-key').value.trim();
    const userId = document.getElementById('snd-user-id').value.trim();
    const recipient = document.getElementById('snd-recipient').value.trim();
    const channel = document.getElementById('snd-channel').value;
    const priority = document.getElementById('snd-priority').value;
    const templateCode = document.getElementById('snd-template-code').value;

    const payload = {
        idempotencyKey: idempKey,
        userId: userId,
        recipient: recipient,
        channel: channel,
        priority: priority
    };

    if (templateCode) {
        payload.templateCode = templateCode;
        try {
            const rawParams = document.getElementById('snd-template-params').value;
            payload.templateParams = JSON.parse(rawParams);
        } catch (e) {
            alert('Invalid JSON in Template Parameters!');
            return;
        }
    } else {
        payload.subject = document.getElementById('snd-subject').value.trim();
        payload.body = document.getElementById('snd-body').value.trim();
    }

    const resultCard = document.getElementById('sandbox-result-card');
    resultCard.style.display = 'none';

    try {
        const response = await fetch('/api/v1/notifications', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        });

        const data = await response.json();
        
        // Display result payload
        document.getElementById('sandbox-result-json').textContent = JSON.stringify(data, null, 2);
        resultCard.style.display = 'block';
        
        // Auto scroll to result card
        resultCard.scrollIntoView({ behavior: 'smooth' });

        // Regenerate key to prepare for next sandbox run
        generateRandomKey();
        
        // Refresh Overview stats
        loadStats();

    } catch (error) {
        alert('Error sending test notification: ' + error.message);
    }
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
    if (!str) return '';
    return str.replace(/&/g, "&amp;")
              .replace(/</g, "&lt;")
              .replace(/>/g, "&gt;")
              .replace(/"/g, "&quot;")
              .replace(/'/g, "&#039;");
}
