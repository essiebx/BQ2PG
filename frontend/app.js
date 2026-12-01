// Global state
let currentStep = 1;
let maxReachedStep = 1;
let credentialsData = null;
let migrationJobId = null;
let migrationInterval = null;
let startTime = null;
let lastLogFetchTime = 0;
let apiToken = null;
let statusPollErrors = 0;
let toastTimer = null;
let tokenModalResolver = null;
let cachedRowCount = null;
let cachedCostInfo = null;
let cachedPgVersion = null;

// Initialize
document.addEventListener('DOMContentLoaded', () => {
    initTheme();

    const urlParams = new URLSearchParams(window.location.search);
    const queryToken = urlParams.get('token');
    apiToken = queryToken || sessionStorage.getItem('bq2pg_token');

    if (queryToken) {
        sessionStorage.setItem('bq2pg_token', queryToken);
        window.history.replaceState({}, document.title, window.location.pathname);
    }

    updateTokenButtonState();
    setupEventListeners();
    updateProgressTracker();
    updateContextSidebar();
    checkApiHealth();
});

// ==========================================================================
// Theme & Topbar Utilities
// ==========================================================================
function initTheme() {
    const saved = localStorage.getItem('bq2pg_theme') || 'dark';
    document.documentElement.setAttribute('data-theme', saved);
}

function toggleTheme() {
    const current = document.documentElement.getAttribute('data-theme') || 'dark';
    const next = current === 'dark' ? 'light' : 'dark';
    document.documentElement.setAttribute('data-theme', next);
    localStorage.setItem('bq2pg_theme', next);
}

async function checkApiHealth() {
    const pill = document.getElementById('healthIndicator');
    const label = pill.querySelector('.health-label');

    try {
        const res = await fetch('/api/health');
        const data = await res.json();
        pill.classList.remove('healthy', 'degraded', 'offline');

        if (data.overall_status === 'healthy') {
            pill.classList.add('healthy');
            label.textContent = 'API Healthy';
        } else {
            pill.classList.add('degraded');
            label.textContent = `API ${data.overall_status || 'Degraded'}`;
        }
    } catch (_) {
        pill.classList.remove('healthy', 'degraded');
        pill.classList.add('offline');
        label.textContent = 'API Offline';
    }
}

function updateTokenButtonState() {
    const btn = document.getElementById('openTokenModalBtn');
    const label = document.getElementById('tokenBtnLabel');
    if (apiToken) {
        btn.classList.add('has-token');
        label.textContent = 'Token Active';
    } else {
        btn.classList.remove('has-token');
        label.textContent = 'API Token';
    }
}

// ==========================================================================
// Event Listeners
// ==========================================================================
function setupEventListeners() {
    // Topbar actions
    document.getElementById('themeToggleBtn').addEventListener('click', toggleTheme);
    document.getElementById('openTokenModalBtn').addEventListener('click', () => openTokenModal());

    // Token modal controls
    document.getElementById('closeTokenModalBtn').addEventListener('click', () => closeTokenModal(null));
    document.getElementById('cancelTokenBtn').addEventListener('click', () => closeTokenModal(null));
    document.getElementById('clearTokenBtn').addEventListener('click', () => {
        apiToken = null;
        sessionStorage.removeItem('bq2pg_token');
        document.getElementById('apiTokenInput').value = '';
        updateTokenButtonState();
        showToast('API token cleared');
        closeTokenModal(null);
    });
    document.getElementById('saveTokenBtn').addEventListener('click', submitTokenModal);
    document.getElementById('apiTokenInput').addEventListener('keydown', (e) => {
        if (e.key === 'Enter') {
            e.preventDefault();
            submitTokenModal();
        } else if (e.key === 'Escape') {
            closeTokenModal(null);
        }
    });
    document.getElementById('toggleApiTokenVis').addEventListener('click', () => {
        const input = document.getElementById('apiTokenInput');
        input.type = input.type === 'password' ? 'text' : 'password';
    });
    document.getElementById('tokenModalBackdrop').addEventListener('click', (e) => {
        if (e.target.id === 'tokenModalBackdrop') {
            closeTokenModal(null);
        }
    });

    // Sidebar stepper navigation for visited steps
    document.querySelectorAll('.step-item').forEach((item) => {
        item.addEventListener('click', () => {
            const targetStep = Number(item.dataset.step);
            if (targetStep <= maxReachedStep && targetStep !== currentStep && !migrationInterval) {
                if (targetStep === 4) {
                    updateSummary();
                }
                goToStep(targetStep);
            }
        });
    });

    // File upload interactions
    const uploadArea = document.getElementById('uploadArea');
    const fileInput = document.getElementById('credentialsFile');
    const browseBtn = document.getElementById('browseFileBtn');
    const replaceBtn = document.getElementById('replaceFileBtn');

    uploadArea.addEventListener('click', (e) => {
        if (e.target !== browseBtn) {
            fileInput.click();
        }
    });
    uploadArea.addEventListener('keydown', (e) => {
        if (e.key === 'Enter' || e.key === ' ') {
            e.preventDefault();
            fileInput.click();
        }
    });
    browseBtn.addEventListener('click', (e) => {
        e.stopPropagation();
        fileInput.click();
    });
    replaceBtn.addEventListener('click', () => fileInput.click());
    uploadArea.addEventListener('dragover', handleDragOver);
    uploadArea.addEventListener('dragleave', handleDragLeave);
    uploadArea.addEventListener('drop', handleDrop);
    fileInput.addEventListener('change', handleFileSelect);

    // Step 1-4 buttons
    document.getElementById('validateCredentials').addEventListener('click', validateCredentials);
    document.getElementById('backToStep1').addEventListener('click', () => goToStep(1));
    document.getElementById('estimateCost').addEventListener('click', estimateCost);
    document.getElementById('testBigQuery').addEventListener('click', testBigQuery);
    document.getElementById('backToStep2').addEventListener('click', () => goToStep(2));
    document.getElementById('testPostgres').addEventListener('click', testPostgres);
    document.getElementById('backToConfig').addEventListener('click', () => goToStep(3));
    document.getElementById('startMigration').addEventListener('click', startMigration);
    document.getElementById('downloadLogsBtn').addEventListener('click', downloadLogs);
    document.getElementById('refreshLogsBtn').addEventListener('click', () => fetchAndRenderLogs(true));
    document.getElementById('copyLogsBtn').addEventListener('click', copyLogsToClipboard);
    document.getElementById('resetBtn').addEventListener('click', resetMigration);

    // Password visibility toggle
    document.getElementById('togglePgPassword').addEventListener('click', () => {
        const input = document.getElementById('pgPassword');
        input.type = input.type === 'password' ? 'text' : 'password';
    });

    // Live context snapshot listeners
    ['projectId', 'dataset', 'table', 'rowLimit', 'whereClause', 'pgHost', 'pgPort', 'pgDatabase', 'pgTable'].forEach(
        (id) => {
            document.getElementById(id).addEventListener('input', updateContextSidebar);
        }
    );
    ['enableValidation', 'dropTable'].forEach((id) => {
        document.getElementById(id).addEventListener('change', updateContextSidebar);
    });
}

// ==========================================================================
// File Upload Handlers
// ==========================================================================
function handleDragOver(e) {
    e.preventDefault();
    e.currentTarget.classList.add('dragover');
}

function handleDragLeave(e) {
    e.currentTarget.classList.remove('dragover');
}

function handleDrop(e) {
    e.preventDefault();
    e.currentTarget.classList.remove('dragover');
    if (e.dataTransfer.files.length > 0) {
        handleFile(e.dataTransfer.files[0]);
    }
}

function handleFileSelect(e) {
    if (e.target.files.length > 0) {
        handleFile(e.target.files[0]);
    }
}

function handleFile(file) {
    if (!file.name.toLowerCase().endsWith('.json')) {
        showStatus('credentialsStatus', 'error', 'Invalid format. Please upload a .json service account file.');
        return;
    }

    const reader = new FileReader();
    reader.onload = (e) => {
        try {
            const parsed = JSON.parse(e.target.result);
            credentialsData = parsed;

            const preview = document.getElementById('credentialPreview');
            const nameEl = document.getElementById('credFileName');
            const metaEl = document.getElementById('credFileMeta');

            nameEl.textContent = file.name;
            const sizeKb = (file.size / 1024).toFixed(1);
            const parts = [`${sizeKb} KB`];
            if (parsed.project_id) parts.push(`Project: ${parsed.project_id}`);
            if (parsed.client_email) parts.push(parsed.client_email);
            metaEl.textContent = parts.join(' • ');

            preview.classList.remove('hidden');
            document.getElementById('validateCredentials').disabled = false;
            showStatus('credentialsStatus', 'success', `Loaded ${file.name}. Click "Validate & Continue" to verify access.`);
            updateContextSidebar();
        } catch (_) {
            credentialsData = null;
            document.getElementById('credentialPreview').classList.add('hidden');
            document.getElementById('validateCredentials').disabled = true;
            showStatus('credentialsStatus', 'error', 'Could not parse JSON. Ensure the file is valid JSON.');
            updateContextSidebar();
        }
    };
    reader.readAsText(file);
}

// ==========================================================================
// Step 1: Validate Credentials
// ==========================================================================
async function validateCredentials() {
    const btn = document.getElementById('validateCredentials');
    setButtonLoading(btn, true, 'Validating...');
    showStatus('credentialsStatus', 'info', 'Authenticating service account with Google BigQuery...');

    try {
        const response = await secureFetch('/api/validate-credentials', {
            method: 'POST',
            body: JSON.stringify({ credentials: credentialsData })
        });
        const result = await response.json();

        if (result.valid) {
            showStatus('credentialsStatus', 'success', 'Credentials verified with Google Cloud BigQuery.');
            if (credentialsData.project_id && !document.getElementById('projectId').value) {
                document.getElementById('projectId').value = credentialsData.project_id;
            }
            updateContextSidebar();
            setTimeout(() => goToStep(2), 550);
        } else {
            showStatus('credentialsStatus', 'error', `Validation failed: ${result.error || 'Invalid credentials'}`);
        }
    } catch (error) {
        showStatus('credentialsStatus', 'error', `Connection error: ${error.message}`);
    } finally {
        setButtonLoading(btn, false);
    }
}

// ==========================================================================
// Step 2: BigQuery Estimate & Connection Test
// ==========================================================================
async function estimateCost() {
    const projectId = document.getElementById('projectId').value.trim();
    const dataset = document.getElementById('dataset').value.trim();
    const table = document.getElementById('table').value.trim();
    const whereClause = document.getElementById('whereClause').value.trim() || null;

    if (!projectId || !dataset || !table) {
        showStatus('bqStatus', 'error', 'Project ID, Dataset, and Table are required to estimate cost.');
        return;
    }

    const btn = document.getElementById('estimateCost');
    setButtonLoading(btn, true, 'Estimating...');
    showStatus('bqStatus', 'info', 'Running BigQuery dry-run query estimate...');

    try {
        const response = await secureFetch('/api/estimate-cost', {
            method: 'POST',
            body: JSON.stringify({
                credentials: credentialsData,
                project_id: projectId,
                dataset,
                table,
                where_clause: whereClause
            })
        });

        const result = await response.json();
        if (result.success) {
            const bytesStr = formatBytes(result.bytes_processed || 0);
            const costStr = `$${Number(result.estimated_cost_usd || 0).toFixed(6)}`;
            cachedCostInfo = `${bytesStr} (${costStr})`;

            document.getElementById('bqBytesVal').textContent = bytesStr;
            document.getElementById('bqCostVal').textContent = `${costStr} USD`;
            document.getElementById('bqMetricsStrip').classList.remove('hidden');

            showStatus('bqStatus', 'info', `Dry-run complete: ${bytesStr} scanned (~${costStr} USD).`);
            updateContextSidebar();
        } else {
            showStatus('bqStatus', 'error', `Estimate failed: ${result.error || 'Unknown error'}`);
        }
    } catch (error) {
        showStatus('bqStatus', 'error', `Error: ${error.message}`);
    } finally {
        setButtonLoading(btn, false);
    }
}

async function testBigQuery() {
    const projectId = document.getElementById('projectId').value.trim();
    const dataset = document.getElementById('dataset').value.trim();
    const table = document.getElementById('table').value.trim();

    if (!projectId || !dataset || !table) {
        showStatus('bqStatus', 'error', 'Project ID, Dataset, and Table are required.');
        return;
    }

    const btn = document.getElementById('testBigQuery');
    setButtonLoading(btn, true, 'Testing...');
    showStatus('bqStatus', 'info', 'Verifying BigQuery table access...');

    try {
        const response = await secureFetch('/api/test-bigquery', {
            method: 'POST',
            body: JSON.stringify({
                credentials: credentialsData,
                project_id: projectId,
                dataset,
                table
            })
        });

        const result = await response.json();
        if (result.success) {
            cachedRowCount = result.row_count;
            document.getElementById('bqRowCountVal').textContent =
                result.row_count != null ? result.row_count.toLocaleString() : 'Unknown';
            document.getElementById('bqMetricsStrip').classList.remove('hidden');

            showStatus(
                'bqStatus',
                'success',
                `Connected to ${result.table}. Found ${result.row_count?.toLocaleString() ?? 'unknown'} rows.`
            );
            updateContextSidebar();
            setTimeout(() => goToStep(3), 600);
        } else {
            showStatus('bqStatus', 'error', `Connection failed: ${result.error || 'Unable to reach table'}`);
        }
    } catch (error) {
        showStatus('bqStatus', 'error', `Error: ${error.message}`);
    } finally {
        setButtonLoading(btn, false);
    }
}

// ==========================================================================
// Step 3: PostgreSQL Connection Test
// ==========================================================================
async function testPostgres() {
    const pgConfig = {
        host: document.getElementById('pgHost').value.trim(),
        port: document.getElementById('pgPort').value,
        database: document.getElementById('pgDatabase').value.trim(),
        user: document.getElementById('pgUser').value.trim(),
        password: document.getElementById('pgPassword').value,
        table: document.getElementById('pgTable').value.trim()
    };

    if (!pgConfig.host || !pgConfig.database || !pgConfig.user || !pgConfig.password || !pgConfig.table) {
        showStatus('pgStatus', 'error', 'All PostgreSQL connection fields and target table name are required.');
        return;
    }

    const btn = document.getElementById('testPostgres');
    setButtonLoading(btn, true, 'Connecting...');
    showStatus('pgStatus', 'info', 'Testing PostgreSQL connectivity...');

    try {
        const response = await secureFetch('/api/test-postgres', {
            method: 'POST',
            body: JSON.stringify(pgConfig)
        });

        const result = await response.json();
        if (result.success) {
            const shortVer = (result.version || '').split(',')[0];
            cachedPgVersion = shortVer || 'Connected';
            showStatus('pgStatus', 'success', `Connected (${shortVer || 'PostgreSQL ready'}).`);
            updateSummary();
            updateContextSidebar();
            setTimeout(() => goToStep(4), 600);
        } else {
            showStatus('pgStatus', 'error', `Connection failed: ${result.error || 'Connection error'}`);
        }
    } catch (error) {
        showStatus('pgStatus', 'error', `Error: ${error.message}`);
    } finally {
        setButtonLoading(btn, false);
    }
}

// ==========================================================================
// Step 4: Execute & Monitor Migration
// ==========================================================================
async function startMigration() {
    const migrationConfig = {
        credentials: credentialsData,
        bigquery: {
            project_id: document.getElementById('projectId').value.trim(),
            dataset: document.getElementById('dataset').value.trim(),
            table: document.getElementById('table').value.trim(),
            row_limit: document.getElementById('rowLimit').value || null,
            where_clause: document.getElementById('whereClause').value.trim() || null,
            enable_validation: document.getElementById('enableValidation').checked
        },
        postgres: {
            host: document.getElementById('pgHost').value.trim(),
            port: document.getElementById('pgPort').value,
            database: document.getElementById('pgDatabase').value.trim(),
            user: document.getElementById('pgUser').value.trim(),
            password: document.getElementById('pgPassword').value,
            table: document.getElementById('pgTable').value.trim(),
            drop_table: document.getElementById('dropTable').checked
        }
    };

    document.getElementById('startMigration').classList.add('hidden');
    document.getElementById('backToConfig').classList.add('hidden');
    document.getElementById('migrationResult').classList.add('hidden');
    document.getElementById('migrationProgress').classList.remove('hidden');

    const pulse = document.getElementById('progressPulse');
    pulse.classList.remove('done', 'failed');
    document.getElementById('progressFill').style.width = '0%';
    document.getElementById('progressPercent').textContent = '0%';
    document.getElementById('progressText').textContent = 'Submitting migration job...';
    document.getElementById('logConsole').textContent = 'Initializing worker job...\n';

    startTime = Date.now();
    lastLogFetchTime = 0;
    statusPollErrors = 0;

    try {
        const response = await secureFetch('/api/start-migration', {
            method: 'POST',
            body: JSON.stringify(migrationConfig)
        });
        const result = await response.json();

        if (result.job_id) {
            migrationJobId = result.job_id;
            document.getElementById('logJobIdBadge').textContent = `Job ${migrationJobId.slice(0, 8)}`;
            fetchAndRenderLogs(false);
            migrationInterval = setInterval(checkMigrationStatus, 1000);
        } else {
            showMigrationError(result.error || 'Failed to start migration');
        }
    } catch (error) {
        showMigrationError(error.message);
    }
}

async function checkMigrationStatus() {
    try {
        const response = await secureFetch(`/api/migration-status/${migrationJobId}`);
        if (!response.ok) {
            statusPollErrors += 1;
            if (response.status === 429 || statusPollErrors >= 5) {
                clearInterval(migrationInterval);
                migrationInterval = null;
                showMigrationError(`Status polling stopped (HTTP ${response.status})`);
            }
            return;
        }

        statusPollErrors = 0;
        const status = await response.json();
        updateMigrationUI(status);

        // Fetch logs periodically (every 12s) to respect /api/migration-logs rate limit
        if (Date.now() - lastLogFetchTime > 12000) {
            fetchAndRenderLogs(false);
        }

        if (status.status === 'completed' || status.status === 'failed') {
            clearInterval(migrationInterval);
            migrationInterval = null;
            fetchAndRenderLogs(false);
            showMigrationResult(status);
        }
    } catch (error) {
        statusPollErrors += 1;
        if (statusPollErrors >= 5) {
            clearInterval(migrationInterval);
            migrationInterval = null;
            showMigrationError('Lost connection to API server while polling status');
        }
    }
}

function updateMigrationUI(status) {
    const extracted = status.rows_extracted || 0;
    const loaded = status.rows_loaded || 0;
    const failed = status.rows_failed || 0;
    const progress = status.progress || 0;

    document.getElementById('rowsExtracted').textContent = extracted.toLocaleString();
    document.getElementById('rowsLoaded').textContent = loaded.toLocaleString();

    const failedEl = document.getElementById('rowsFailed');
    failedEl.textContent = failed.toLocaleString();
    failedEl.classList.toggle('accent-error', failed > 0);

    const elapsedSec = Math.max(1, Math.floor((Date.now() - startTime) / 1000));
    document.getElementById('elapsedTime').textContent = formatTime(elapsedSec);

    const rate = Math.round(loaded / elapsedSec);
    document.getElementById('throughputRate').textContent = `${rate.toLocaleString()}/s`;

    document.getElementById('progressFill').style.width = `${progress}%`;
    document.getElementById('progressPercent').textContent = `${progress}%`;
    document.getElementById('progressText').textContent = status.message || 'Processing chunks...';
}

function showMigrationResult(status) {
    const banner = document.getElementById('migrationResult');
    const icon = document.getElementById('resultIcon');
    const title = document.getElementById('resultTitle');
    const message = document.getElementById('resultMessage');
    const pulse = document.getElementById('progressPulse');

    banner.classList.remove('hidden', 'success', 'error');
    document.getElementById('resetBtn').classList.remove('hidden');

    if (status.status === 'completed') {
        banner.classList.add('success');
        pulse.classList.add('done');
        icon.innerHTML = '&#10003;';
        title.textContent = 'Migration Completed';
        message.textContent = `${(status.rows_loaded || 0).toLocaleString()} records loaded into PostgreSQL.`;
        document.getElementById('progressFill').style.width = '100%';
        document.getElementById('progressPercent').textContent = '100%';
    } else {
        banner.classList.add('error');
        pulse.classList.add('failed');
        icon.innerHTML = '&#10005;';
        title.textContent = 'Migration Failed';
        message.textContent = status.error || 'An error occurred during migration. Inspect logs below for details.';
    }
}

function showMigrationError(error) {
    if (migrationInterval) {
        clearInterval(migrationInterval);
        migrationInterval = null;
    }

    const banner = document.getElementById('migrationResult');
    const pulse = document.getElementById('progressPulse');
    banner.classList.remove('hidden', 'success');
    banner.classList.add('error');
    pulse.classList.add('failed');

    document.getElementById('resultIcon').innerHTML = '&#10005;';
    document.getElementById('resultTitle').textContent = 'Migration Failed';
    document.getElementById('resultMessage').textContent = error;
    document.getElementById('resetBtn').classList.remove('hidden');
    document.getElementById('backToConfig').classList.remove('hidden');
}

async function fetchAndRenderLogs(manual = false) {
    if (!migrationJobId) return;
    lastLogFetchTime = Date.now();

    try {
        const response = await secureFetch(`/api/migration-logs/${migrationJobId}`);
        if (!response.ok) {
            if (manual) showToast(`Unable to refresh logs (HTTP ${response.status})`);
            return;
        }
        const logs = await response.text();
        const consoleEl = document.getElementById('logConsole');
        consoleEl.textContent = logs.trim() ? logs : 'No log entries recorded yet...';
        consoleEl.scrollTop = consoleEl.scrollHeight;
        if (manual) showToast('Logs refreshed');
    } catch (error) {
        if (manual) showToast(`Failed to fetch logs: ${error.message}`);
    }
}

async function copyLogsToClipboard() {
    const text = document.getElementById('logConsole').textContent;
    if (!text) return;

    try {
        await navigator.clipboard.writeText(text);
        showToast('Logs copied to clipboard');
    } catch (_) {
        showToast('Could not copy logs to clipboard');
    }
}

async function downloadLogs() {
    if (!migrationJobId) return;

    try {
        const response = await secureFetch(`/api/migration-logs/${migrationJobId}`);
        if (!response.ok) {
            showToast(`Failed to download logs (HTTP ${response.status})`);
            return;
        }
        const logs = await response.text();
        const blob = new Blob([logs], { type: 'text/plain' });
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = `migration-${migrationJobId}.log`;
        a.click();
        URL.revokeObjectURL(url);
    } catch (error) {
        showToast(`Failed to download logs: ${error.message}`);
    }
}

// ==========================================================================
// Navigation & Summary
// ==========================================================================
function goToStep(step) {
    if (step > maxReachedStep) {
        maxReachedStep = step;
    }

    document.querySelectorAll('.step-content').forEach((el) => el.classList.remove('active'));
    const nextEl = document.getElementById(`step${step}`);
    if (nextEl) {
        nextEl.classList.add('active');
    }

    currentStep = step;
    updateProgressTracker();
    window.scrollTo({ top: 0, behavior: 'smooth' });
}

function updateProgressTracker() {
    document.querySelectorAll('.step-item').forEach((item) => {
        const stepNum = Number(item.dataset.step);
        const badge = item.querySelector('.step-badge');

        item.classList.remove('active', 'completed', 'clickable');

        if (stepNum < currentStep) {
            item.classList.add('completed', 'clickable');
            badge.textContent = '✓';
        } else if (stepNum === currentStep) {
            item.classList.add('active');
            badge.textContent = String(stepNum);
        } else if (stepNum <= maxReachedStep) {
            item.classList.add('clickable');
            badge.textContent = String(stepNum);
        } else {
            badge.textContent = String(stepNum);
        }
    });
}

function updateSummary() {
    const project = document.getElementById('projectId').value.trim();
    const dataset = document.getElementById('dataset').value.trim();
    const table = document.getElementById('table').value.trim();

    const pgHost = document.getElementById('pgHost').value.trim();
    const pgPort = document.getElementById('pgPort').value;
    const pgDb = document.getElementById('pgDatabase').value.trim();
    const pgTable = document.getElementById('pgTable').value.trim();

    const rowLimit = document.getElementById('rowLimit').value;
    const whereClause = document.getElementById('whereClause').value.trim();
    const validation = document.getElementById('enableValidation').checked;
    const dropTable = document.getElementById('dropTable').checked;

    document.getElementById('summarySource').textContent = `${project}.${dataset}.${table}`;
    document.getElementById('summaryDest').textContent = `${pgHost}:${pgPort}/${pgDb}.${pgTable}`;
    document.getElementById('summaryRows').textContent = rowLimit ? Number(rowLimit).toLocaleString() : 'All records';

    const wherePill = document.getElementById('summaryWherePill');
    if (whereClause) {
        document.getElementById('summaryWhere').textContent = whereClause;
        wherePill.classList.remove('hidden');
    } else {
        wherePill.classList.add('hidden');
    }

    document.getElementById('summaryValidation').textContent = validation ? 'Enabled' : 'Off';

    const dropPill = document.getElementById('summaryDropPill');
    document.getElementById('summaryDrop').textContent = dropTable ? 'Yes (Overwrite)' : 'No (Append)';
    dropPill.classList.toggle('warn', dropTable);
}

function updateContextSidebar() {
    const authEl = document.getElementById('ctxAuth');
    if (credentialsData) {
        authEl.textContent = credentialsData.project_id || 'JSON Loaded';
        authEl.classList.remove('muted');
    } else {
        authEl.textContent = 'Not loaded';
        authEl.classList.add('muted');
    }

    const project = document.getElementById('projectId').value.trim();
    const dataset = document.getElementById('dataset').value.trim();
    const table = document.getElementById('table').value.trim();
    const sourceEl = document.getElementById('ctxSource');

    if (project && dataset && table) {
        sourceEl.textContent = `${project}.${dataset}.${table}`;
        sourceEl.classList.remove('muted');
    } else {
        sourceEl.textContent = 'Not configured';
        sourceEl.classList.add('muted');
    }

    const pgHost = document.getElementById('pgHost').value.trim();
    const pgDb = document.getElementById('pgDatabase').value.trim();
    const pgTable = document.getElementById('pgTable').value.trim();
    const destEl = document.getElementById('ctxDest');

    if (pgHost && pgDb && pgTable) {
        destEl.textContent = `${pgHost}/${pgDb}.${pgTable}`;
        destEl.classList.remove('muted');
    } else {
        destEl.textContent = 'Not configured';
        destEl.classList.add('muted');
    }

    const badgesEl = document.getElementById('ctxBadges');
    const badges = [];
    if (cachedRowCount != null) {
        badges.push(`<span class="ctx-badge accent">${cachedRowCount.toLocaleString()} rows</span>`);
    }
    if (cachedCostInfo) {
        badges.push(`<span class="ctx-badge">${escapeHtml(cachedCostInfo)}</span>`);
    }
    if (cachedPgVersion) {
        badges.push(`<span class="ctx-badge success">${escapeHtml(cachedPgVersion)}</span>`);
    }
    if (document.getElementById('enableValidation').checked) {
        badges.push('<span class="ctx-badge">Validation On</span>');
    }

    if (badges.length > 0) {
        badgesEl.innerHTML = badges.join('');
        badgesEl.classList.remove('hidden');
    } else {
        badgesEl.innerHTML = '';
        badgesEl.classList.add('hidden');
    }
}

function resetMigration() {
    if (migrationInterval) {
        clearInterval(migrationInterval);
        migrationInterval = null;
    }

    currentStep = 1;
    maxReachedStep = 1;
    credentialsData = null;
    migrationJobId = null;
    cachedRowCount = null;
    cachedCostInfo = null;
    cachedPgVersion = null;

    document.getElementById('credentialsFile').value = '';
    document.getElementById('credentialPreview').classList.add('hidden');
    document.getElementById('validateCredentials').disabled = true;
    document.getElementById('credentialsStatus').classList.add('hidden');
    document.getElementById('bqStatus').classList.add('hidden');
    document.getElementById('pgStatus').classList.add('hidden');
    document.getElementById('bqMetricsStrip').classList.add('hidden');

    document.getElementById('bigqueryForm').reset();
    document.getElementById('postgresForm').reset();

    document.getElementById('migrationProgress').classList.add('hidden');
    document.getElementById('migrationResult').classList.add('hidden');
    document.getElementById('startMigration').classList.remove('hidden');
    document.getElementById('backToConfig').classList.remove('hidden');
    document.getElementById('resetBtn').classList.add('hidden');

    updateContextSidebar();
    goToStep(1);
}

// ==========================================================================
// UI Helpers (Status, Spinner, Modal, Toast)
// ==========================================================================
function showStatus(elementId, type, message) {
    const el = document.getElementById(elementId);
    el.className = `status-message ${type}`;

    const icons = {
        success: '<svg class="status-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><polyline points="20 6 9 17 4 12"/></svg>',
        error: '<svg class="status-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><circle cx="12" cy="12" r="10"/><line x1="15" y1="9" x2="9" y2="15"/><line x1="9" y1="9" x2="15" y2="15"/></svg>',
        info: '<svg class="status-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><circle cx="12" cy="12" r="10"/><line x1="12" y1="16" x2="12" y2="12"/><line x1="12" y1="8" x2="12.01" y2="8"/></svg>'
    };

    el.innerHTML = `${icons[type] || ''}<span>${escapeHtml(message)}</span>`;
    el.classList.remove('hidden');
}

function setButtonLoading(btn, isLoading, loadingText = 'Working...') {
    if (isLoading) {
        btn.dataset.origHtml = btn.innerHTML;
        btn.disabled = true;
        btn.innerHTML = `<span class="spinner"></span><span>${escapeHtml(loadingText)}</span>`;
    } else {
        btn.disabled = false;
        if (btn.dataset.origHtml) {
            btn.innerHTML = btn.dataset.origHtml;
            delete btn.dataset.origHtml;
        }
    }
}

function formatBytes(bytes) {
    if (!bytes || bytes === 0) return '0 B';
    const units = ['B', 'KB', 'MB', 'GB', 'TB'];
    const i = Math.min(units.length - 1, Math.floor(Math.log(bytes) / Math.log(1024)));
    return `${(bytes / Math.pow(1024, i)).toFixed(2)} ${units[i]}`;
}

function formatTime(seconds) {
    const h = Math.floor(seconds / 3600);
    const m = Math.floor((seconds % 3600) / 60);
    const s = seconds % 60;

    if (h > 0) return `${h}h ${m}m ${s}s`;
    if (m > 0) return `${m}m ${s}s`;
    return `${s}s`;
}

function escapeHtml(str) {
    return String(str)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
}

function showToast(message) {
    const toast = document.getElementById('toast');
    toast.textContent = message;
    toast.classList.remove('hidden');

    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
        toast.classList.add('hidden');
    }, 3000);
}

// ==========================================================================
// API Token Modal & Security-aware Fetch Wrapper
// ==========================================================================
function openTokenModal() {
    return new Promise((resolve) => {
        tokenModalResolver = resolve;
        const input = document.getElementById('apiTokenInput');
        input.value = apiToken || '';
        document.getElementById('tokenModalBackdrop').classList.remove('hidden');
        setTimeout(() => input.focus(), 30);
    });
}

function submitTokenModal() {
    const val = document.getElementById('apiTokenInput').value.trim();
    if (val) {
        apiToken = val;
        sessionStorage.setItem('bq2pg_token', val);
        updateTokenButtonState();
        showToast('API token saved for this session');
        closeTokenModal(val);
    } else {
        closeTokenModal(null);
    }
}

function closeTokenModal(result) {
    document.getElementById('tokenModalBackdrop').classList.add('hidden');
    if (tokenModalResolver) {
        const resolver = tokenModalResolver;
        tokenModalResolver = null;
        resolver(result);
    }
}

async function secureFetch(url, options = {}) {
    const makeHeaders = () => {
        const headers = {
            'Content-Type': 'application/json',
            ...options.headers
        };
        if (apiToken) {
            headers['X-API-Token'] = apiToken;
        }
        return headers;
    };

    let response = await fetch(url, {
        ...options,
        headers: makeHeaders()
    });

    if (response.status === 401) {
        const enteredToken = await openTokenModal();
        if (enteredToken) {
            response = await fetch(url, {
                ...options,
                headers: makeHeaders()
            });
        } else {
            sessionStorage.removeItem('bq2pg_token');
            apiToken = null;
            updateTokenButtonState();
        }
    }

    return response;
}
