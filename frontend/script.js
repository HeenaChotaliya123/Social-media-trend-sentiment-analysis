/**
 * =========================================================================
 *  Project: Social Media Trend & Sentiment Analysis — Dashboard
 *  File:    script.js
 *  Desc:    Loads CSV data via fetch(), parses it, and renders interactive
 *           charts using Chart.js. Handles navigation, spike detection,
 *           and all dashboard interactivity.
 * =========================================================================
 */

// ─── Chart.js Global Defaults ────────────────────────────────────────
Chart.defaults.color = '#94a3b8';
Chart.defaults.borderColor = 'rgba(255, 255, 255, 0.06)';
Chart.defaults.font.family = "'Inter', sans-serif";
Chart.defaults.font.size = 12;
Chart.defaults.plugins.legend.labels.padding = 16;
Chart.defaults.plugins.legend.labels.usePointStyle = true;
Chart.defaults.plugins.legend.labels.pointStyleWidth = 10;

// ─── Color Palette ───────────────────────────────────────────────────
const COLORS = {
    positive: '#10b981',
    negative: '#f43f5e',
    neutral: '#6366f1',
    blue: '#3b82f6',
    purple: '#8b5cf6',
    cyan: '#06b6d4',
    amber: '#f59e0b',
    rose: '#f43f5e',
    emerald: '#10b981',
    indigo: '#6366f1',

    // Semi-transparent versions
    positiveAlpha: 'rgba(16, 185, 129, 0.15)',
    negativeAlpha: 'rgba(244, 63, 94, 0.15)',
    neutralAlpha: 'rgba(99, 102, 241, 0.15)',
    blueAlpha: 'rgba(59, 130, 246, 0.15)',
    purpleAlpha: 'rgba(139, 92, 246, 0.15)',

    // Gradient palette for bar charts
    bar: [
        '#3b82f6', '#8b5cf6', '#06b6d4', '#10b981', '#f59e0b',
        '#f43f5e', '#6366f1', '#ec4899', '#14b8a6', '#a855f7',
        '#0ea5e9', '#22c55e', '#eab308', '#ef4444', '#8b5cf6',
        '#06b6d4', '#f97316', '#84cc16', '#e879f9', '#2dd4bf',
    ],
};

// ─── State ───────────────────────────────────────────────────────────
const chartInstances = {};  // Track chart instances for cleanup
let dashboardData = {};     // Stores all loaded CSV data

// ─── CSV Parser ──────────────────────────────────────────────────────
/**
 * Parse a CSV string into an array of objects.
 *
 * Each row becomes an object with keys from the header row.
 * Numeric values are auto-detected and converted to Numbers.
 *
 * @param {string} csvText - Raw CSV text content
 * @returns {Array<Object>} Array of row objects
 */
function parseCSV(csvText) {
    const lines = csvText.trim().split('\n');
    if (lines.length < 2) return [];

    const headers = lines[0].split(',').map(h => h.trim());
    const rows = [];

    for (let i = 1; i < lines.length; i++) {
        const values = lines[i].split(',').map(v => v.trim());
        if (values.length !== headers.length) continue; // Skip malformed rows

        const row = {};
        headers.forEach((header, idx) => {
            const val = values[idx];
            // Auto-detect numeric values
            row[header] = isNaN(val) || val === '' ? val : Number(val);
        });
        rows.push(row);
    }

    return rows;
}

// ─── Data Loader ─────────────────────────────────────────────────────
/**
 * Load a CSV file from the /data folder using fetch().
 *
 * Note: fetch() requires a local server (e.g., python -m http.server).
 * The file:// protocol blocks cross-origin requests.
 *
 * @param {string} filename - CSV filename in /data folder
 * @returns {Promise<Array<Object>>} Parsed rows
 */
async function loadCSV(filename) {
    try {
        const response = await fetch(`data/${filename}`);
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        const text = await response.text();
        return parseCSV(text);
    } catch (error) {
        console.error(`Failed to load ${filename}:`, error);
        return [];
    }
}

/**
 * Load all CSV data files in parallel.
 * Stores results in the global dashboardData object.
 */
async function loadAllData() {
    const files = {
        sentimentDist: 'sentiment_distribution.csv',
        sentimentTime: 'sentiment_over_time.csv',
        hashtags: 'hashtag_trends.csv',
        keywords: 'keyword_trends.csv',
        positiveWords: 'positive_influencers.csv',
        negativeWords: 'negative_influencers.csv',
        locations: 'location_sentiment.csv',
        hourlyActivity: 'hourly_activity.csv',
    };

    // Load all files in parallel using Promise.all
    const entries = Object.entries(files);
    const results = await Promise.all(
        entries.map(([key, file]) => loadCSV(file))
    );

    // Map results back to keys
    entries.forEach(([key], idx) => {
        dashboardData[key] = results[idx];
    });

    return dashboardData;
}

// ─── Chart Utilities ─────────────────────────────────────────────────
/**
 * Destroy an existing chart before re-rendering.
 * Prevents Chart.js "canvas already in use" errors.
 */
function destroyChart(id) {
    if (chartInstances[id]) {
        chartInstances[id].destroy();
        delete chartInstances[id];
    }
}

/**
 * Create a gradient fill for line/area charts.
 */
function createGradient(ctx, color, height = 320) {
    const gradient = ctx.createLinearGradient(0, 0, 0, height);
    gradient.addColorStop(0, color.replace(')', ', 0.3)').replace('rgb', 'rgba'));
    gradient.addColorStop(1, color.replace(')', ', 0.0)').replace('rgb', 'rgba'));
    return gradient;
}

// ─── Number Formatting ───────────────────────────────────────────────
function formatNumber(num) {
    if (num >= 1000000) return (num / 1000000).toFixed(1) + 'M';
    if (num >= 1000) return (num / 1000).toFixed(1) + 'K';
    return num.toLocaleString();
}

// ───────────────────────────────────────────────────────────────────────
//  SECTION 1: SENTIMENT DASHBOARD
// ───────────────────────────────────────────────────────────────────────

/**
 * Render the sentiment pie/doughnut chart.
 */
function renderSentimentPie(data) {
    destroyChart('sentimentPie');
    const ctx = document.getElementById('sentimentPie').getContext('2d');

    chartInstances['sentimentPie'] = new Chart(ctx, {
        type: 'doughnut',
        data: {
            labels: data.map(d => d.sentiment_label),
            datasets: [{
                data: data.map(d => d.count),
                backgroundColor: [COLORS.positive, COLORS.negative, COLORS.neutral],
                borderColor: 'rgba(10, 14, 26, 0.8)',
                borderWidth: 3,
                hoverBorderWidth: 0,
                hoverOffset: 8,
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            cutout: '68%',
            plugins: {
                legend: {
                    position: 'bottom',
                    labels: { padding: 20, font: { size: 13, weight: '500' } }
                },
                tooltip: {
                    backgroundColor: 'rgba(17, 24, 39, 0.95)',
                    borderColor: 'rgba(255, 255, 255, 0.1)',
                    borderWidth: 1,
                    padding: 14,
                    cornerRadius: 10,
                    titleFont: { size: 13, weight: '600' },
                    bodyFont: { size: 12 },
                    callbacks: {
                        label: (ctx) => {
                            const pct = data[ctx.dataIndex].percentage;
                            return ` ${ctx.label}: ${formatNumber(ctx.raw)} (${pct}%)`;
                        }
                    }
                }
            },
            animation: {
                animateScale: true,
                animateRotate: true,
                duration: 1200,
                easing: 'easeOutQuart',
            }
        }
    });
}

/**
 * Render the sentiment over time line chart.
 * Includes spike annotations where sentiment deviates significantly.
 */
function renderSentimentTimeline(data) {
    destroyChart('sentimentTimeline');
    const ctx = document.getElementById('sentimentTimeline').getContext('2d');

    // Detect spikes: days where positive% or negative% deviate by > 3% from avg
    const avgPos = data.reduce((s, d) => s + d.positive_pct, 0) / data.length;
    const avgNeg = data.reduce((s, d) => s + d.negative_pct, 0) / data.length;

    // Create point radius arrays to highlight spikes
    const posPointRadius = data.map(d => Math.abs(d.positive_pct - avgPos) > 4 ? 7 : 0);
    const negPointRadius = data.map(d => Math.abs(d.negative_pct - avgNeg) > 4 ? 7 : 0);

    chartInstances['sentimentTimeline'] = new Chart(ctx, {
        type: 'line',
        data: {
            labels: data.map(d => {
                const parts = d.tweet_date.split('-');
                return `${parts[1]}/${parts[2]}`;
            }),
            datasets: [
                {
                    label: 'Positive %',
                    data: data.map(d => d.positive_pct),
                    borderColor: COLORS.positive,
                    backgroundColor: COLORS.positiveAlpha,
                    fill: true,
                    tension: 0.4,
                    borderWidth: 2.5,
                    pointRadius: posPointRadius,
                    pointBackgroundColor: COLORS.positive,
                    pointBorderColor: '#fff',
                    pointBorderWidth: 2,
                    pointHoverRadius: 6,
                },
                {
                    label: 'Negative %',
                    data: data.map(d => d.negative_pct),
                    borderColor: COLORS.negative,
                    backgroundColor: COLORS.negativeAlpha,
                    fill: true,
                    tension: 0.4,
                    borderWidth: 2.5,
                    pointRadius: negPointRadius,
                    pointBackgroundColor: COLORS.negative,
                    pointBorderColor: '#fff',
                    pointBorderWidth: 2,
                    pointHoverRadius: 6,
                },
                {
                    label: 'Neutral %',
                    data: data.map(d => d.neutral_pct),
                    borderColor: COLORS.neutral,
                    backgroundColor: COLORS.neutralAlpha,
                    fill: true,
                    tension: 0.4,
                    borderWidth: 2,
                    pointRadius: 0,
                    pointHoverRadius: 5,
                }
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            interaction: { mode: 'index', intersect: false },
            plugins: {
                legend: {
                    position: 'top',
                    labels: { padding: 16, font: { size: 12, weight: '500' } }
                },
                tooltip: {
                    backgroundColor: 'rgba(17, 24, 39, 0.95)',
                    borderColor: 'rgba(255, 255, 255, 0.1)',
                    borderWidth: 1,
                    padding: 14,
                    cornerRadius: 10,
                }
            },
            scales: {
                x: {
                    grid: { display: false },
                    ticks: { maxRotation: 45, font: { size: 11 } }
                },
                y: {
                    grid: { color: 'rgba(255,255,255,0.04)' },
                    ticks: { callback: v => v + '%' },
                    min: 0,
                    max: 55,
                }
            },
            animation: { duration: 1500, easing: 'easeOutQuart' }
        }
    });
}

/**
 * Render the hourly activity bar chart.
 */
function renderHourlyActivity(data) {
    destroyChart('hourlyActivity');
    const ctx = document.getElementById('hourlyActivity').getContext('2d');

    const gradient = ctx.createLinearGradient(0, 0, 0, 280);
    gradient.addColorStop(0, COLORS.blue);
    gradient.addColorStop(1, COLORS.purple);

    chartInstances['hourlyActivity'] = new Chart(ctx, {
        type: 'bar',
        data: {
            labels: data.map(d => `${String(d.tweet_hour).padStart(2, '0')}:00`),
            datasets: [{
                label: 'Tweet Volume',
                data: data.map(d => d.count),
                backgroundColor: data.map((d, i) => {
                    const intensity = d.count / Math.max(...data.map(x => x.count));
                    return `rgba(59, 130, 246, ${0.3 + intensity * 0.7})`;
                }),
                borderRadius: 6,
                borderSkipped: false,
                barPercentage: 0.7,
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { display: false },
                tooltip: {
                    backgroundColor: 'rgba(17, 24, 39, 0.95)',
                    borderColor: 'rgba(255, 255, 255, 0.1)',
                    borderWidth: 1,
                    padding: 12,
                    cornerRadius: 10,
                    callbacks: {
                        label: ctx => ` ${formatNumber(ctx.raw)} tweets`
                    }
                }
            },
            scales: {
                x: {
                    grid: { display: false },
                    ticks: { font: { size: 10 }, maxRotation: 0 }
                },
                y: {
                    grid: { color: 'rgba(255,255,255,0.04)' },
                    ticks: { callback: v => formatNumber(v) }
                }
            },
            animation: { duration: 1200, easing: 'easeOutQuart' }
        }
    });
}

// ───────────────────────────────────────────────────────────────────────
//  SECTION 2: TRENDING HASHTAGS
// ───────────────────────────────────────────────────────────────────────

/**
 * Render the top hashtags horizontal bar chart.
 */
function renderHashtagChart(data) {
    destroyChart('hashtagChart');
    const ctx = document.getElementById('hashtagChart').getContext('2d');
    const top10 = data.slice(0, 10);

    chartInstances['hashtagChart'] = new Chart(ctx, {
        type: 'bar',
        data: {
            labels: top10.map(d => '#' + d.hashtag),
            datasets: [{
                label: 'Mentions',
                data: top10.map(d => d.total_count),
                backgroundColor: COLORS.bar.slice(0, 10).map(c => c + '99'),
                borderColor: COLORS.bar.slice(0, 10),
                borderWidth: 1.5,
                borderRadius: 8,
                borderSkipped: false,
                barPercentage: 0.6,
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            indexAxis: 'y',
            plugins: {
                legend: { display: false },
                tooltip: {
                    backgroundColor: 'rgba(17, 24, 39, 0.95)',
                    borderColor: 'rgba(255, 255, 255, 0.1)',
                    borderWidth: 1,
                    padding: 14,
                    cornerRadius: 10,
                    callbacks: {
                        label: ctx => ` ${formatNumber(ctx.raw)} total mentions`
                    }
                }
            },
            scales: {
                x: {
                    grid: { color: 'rgba(255,255,255,0.04)' },
                    ticks: { callback: v => formatNumber(v) }
                },
                y: {
                    grid: { display: false },
                    ticks: { font: { size: 13, weight: '600' } }
                }
            },
            animation: { duration: 1500, easing: 'easeOutQuart' }
        }
    });
}

/**
 * Render the hashtag data table.
 */
function renderHashtagTable(data) {
    const tbody = document.getElementById('hashtagTableBody');
    if (!tbody) return;

    const maxCount = data.length > 0 ? data[0].total_count : 1;

    tbody.innerHTML = data.map((d, i) => {
        const rankClass = i === 0 ? 'gold' : i === 1 ? 'silver' : i === 2 ? 'bronze' : 'default';
        const barWidth = (d.total_count / maxCount * 100).toFixed(0);
        return `
            <tr>
                <td><span class="rank ${rankClass}">${i + 1}</span></td>
                <td style="font-weight:600; color:#f1f5f9">#${d.hashtag}</td>
                <td>
                    <div class="bar-cell">
                        <span>${formatNumber(d.total_count)}</span>
                        <div class="mini-bar" style="width:${barWidth}%; background: ${COLORS.bar[i % COLORS.bar.length]}"></div>
                    </div>
                </td>
                <td>${d.unique_days} days</td>
            </tr>
        `;
    }).join('');
}

// ───────────────────────────────────────────────────────────────────────
//  SECTION 3: KEYWORD ANALYSIS
// ───────────────────────────────────────────────────────────────────────

/**
 * Render the keyword frequency bar chart.
 */
function renderKeywordChart(data) {
    destroyChart('keywordChart');
    const ctx = document.getElementById('keywordChart').getContext('2d');
    const top10 = data.slice(0, 10);

    chartInstances['keywordChart'] = new Chart(ctx, {
        type: 'bar',
        data: {
            labels: top10.map(d => d.keyword),
            datasets: [{
                label: 'Frequency',
                data: top10.map(d => d.count),
                backgroundColor: COLORS.bar.map(c => c + '80'),
                borderColor: COLORS.bar,
                borderWidth: 1.5,
                borderRadius: 6,
                borderSkipped: false,
                barPercentage: 0.65,
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { display: false },
                tooltip: {
                    backgroundColor: 'rgba(17, 24, 39, 0.95)',
                    borderColor: 'rgba(255, 255, 255, 0.1)',
                    borderWidth: 1,
                    padding: 12,
                    cornerRadius: 10,
                    callbacks: {
                        label: ctx => ` ${formatNumber(ctx.raw)} occurrences`
                    }
                }
            },
            scales: {
                x: {
                    grid: { display: false },
                    ticks: { font: { size: 11, weight: '500' }, maxRotation: 45 }
                },
                y: {
                    grid: { color: 'rgba(255,255,255,0.04)' },
                    ticks: { callback: v => formatNumber(v) }
                }
            },
            animation: { duration: 1200, easing: 'easeOutQuart' }
        }
    });
}

/**
 * Render the positive and negative word tag clouds.
 */
function renderWordTags(positiveData, negativeData) {
    const posContainer = document.getElementById('positiveWords');
    const negContainer = document.getElementById('negativeWords');
    if (!posContainer || !negContainer) return;

    posContainer.innerHTML = positiveData.map(d =>
        `<span class="word-tag positive">${d.word} <span class="freq">${formatNumber(d.frequency)}</span></span>`
    ).join('');

    negContainer.innerHTML = negativeData.map(d =>
        `<span class="word-tag negative">${d.word} <span class="freq">${formatNumber(d.frequency)}</span></span>`
    ).join('');
}

// ───────────────────────────────────────────────────────────────────────
//  SECTION 4: ADVANCED ANALYTICS
// ───────────────────────────────────────────────────────────────────────

/**
 * Render the hashtag vs keyword comparison chart.
 * Shows top 10 hashtags alongside the top 10 keywords.
 */
function renderComparisonChart(hashtags, keywords) {
    destroyChart('comparisonChart');
    const ctx = document.getElementById('comparisonChart').getContext('2d');

    // Take top 10 of each
    const topH = hashtags.slice(0, 10);
    const topK = keywords.slice(0, 10);
    const allLabels = [
        ...topH.map(d => '#' + d.hashtag),
        ...topK.map(d => d.keyword)
    ];
    const hashData = [...topH.map(d => d.total_count), ...Array(10).fill(0)];
    const keyData = [...Array(10).fill(0), ...topK.map(d => d.count)];

    chartInstances['comparisonChart'] = new Chart(ctx, {
        type: 'bar',
        data: {
            labels: allLabels,
            datasets: [
                {
                    label: 'Hashtag Mentions',
                    data: hashData,
                    backgroundColor: COLORS.blueAlpha,
                    borderColor: COLORS.blue,
                    borderWidth: 1.5,
                    borderRadius: 6,
                },
                {
                    label: 'Keyword Frequency',
                    data: keyData,
                    backgroundColor: COLORS.purpleAlpha,
                    borderColor: COLORS.purple,
                    borderWidth: 1.5,
                    borderRadius: 6,
                }
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    position: 'top',
                    labels: { padding: 14, font: { size: 12, weight: '500' } }
                },
                tooltip: {
                    backgroundColor: 'rgba(17, 24, 39, 0.95)',
                    borderColor: 'rgba(255, 255, 255, 0.1)',
                    borderWidth: 1,
                    padding: 12,
                    cornerRadius: 10,
                }
            },
            scales: {
                x: {
                    grid: { display: false },
                    ticks: { font: { size: 10 }, maxRotation: 60 }
                },
                y: {
                    grid: { color: 'rgba(255,255,255,0.04)' },
                    ticks: { callback: v => formatNumber(v) }
                }
            },
            animation: { duration: 1300, easing: 'easeOutQuart' }
        }
    });
}

/**
 * Detect and display sentiment spikes from the time series data.
 * A spike is when positive% or negative% deviates > 3 points from mean.
 */
function renderSpikes(data) {
    const container = document.getElementById('spikeList');
    if (!container) return;

    const avgPos = data.reduce((s, d) => s + d.positive_pct, 0) / data.length;
    const avgNeg = data.reduce((s, d) => s + d.negative_pct, 0) / data.length;

    const spikes = data.filter(d =>
        Math.abs(d.positive_pct - avgPos) > 3 || Math.abs(d.negative_pct - avgNeg) > 3
    ).map(d => {
        const posDev = d.positive_pct - avgPos;
        const negDev = d.negative_pct - avgNeg;
        const isPoSpike = Math.abs(posDev) > 3;
        const isNegSpike = Math.abs(negDev) > 3;

        return {
            date: d.tweet_date,
            type: isPoSpike && posDev > 0 ? 'Positive Surge' :
                  isNegSpike && negDev > 0 ? 'Negative Surge' :
                  isPoSpike && posDev < 0 ? 'Positive Drop' : 'Negative Drop',
            detail: isPoSpike
                ? `Positive: ${d.positive_pct}% (avg: ${avgPos.toFixed(1)}%, Δ${posDev > 0 ? '+' : ''}${posDev.toFixed(1)}%)`
                : `Negative: ${d.negative_pct}% (avg: ${avgNeg.toFixed(1)}%, Δ${negDev > 0 ? '+' : ''}${negDev.toFixed(1)}%)`,
            isUp: (isPoSpike && posDev > 0) || (isNegSpike && negDev < 0),
        };
    });

    if (spikes.length === 0) {
        container.innerHTML = '<li class="spike-item" style="color:var(--text-muted)">No significant spikes detected</li>';
        return;
    }

    container.innerHTML = spikes.map(s => `
        <li class="spike-item">
            <span class="spike-indicator ${s.isUp ? 'positive-spike' : 'negative-spike'}"></span>
            <span class="spike-date">${s.date}</span>
            <span class="spike-detail">${s.detail}</span>
            <span class="spike-type ${s.isUp ? 'up' : 'down'}">${s.type}</span>
        </li>
    `).join('');
}

/**
 * Render location sentiment cards.
 */
function renderLocations(data) {
    const container = document.getElementById('locationGrid');
    if (!container) return;

    container.innerHTML = data.map(d => {
        const posW = (d.Positive / d.total * 100).toFixed(0);
        const negW = (d.Negative / d.total * 100).toFixed(0);
        const neuW = (d.Neutral / d.total * 100).toFixed(0);
        return `
            <div class="location-card">
                <div class="location-name">${d.location}</div>
                <div class="location-bar">
                    <div class="seg-pos" style="width:${posW}%"></div>
                    <div class="seg-neg" style="width:${negW}%"></div>
                    <div class="seg-neu" style="width:${neuW}%"></div>
                </div>
                <div class="location-stats">
                    <span style="color:${COLORS.positive}">▲ ${posW}%</span> · 
                    <span style="color:${COLORS.negative}">▼ ${negW}%</span> · 
                    <span style="color:${COLORS.neutral}">● ${neuW}%</span> · 
                    ${formatNumber(d.total)} tweets
                </div>
            </div>
        `;
    }).join('');
}

// ─── Navigation ──────────────────────────────────────────────────────

/**
 * Switch between dashboard sections.
 * Re-renders charts when switching to a section (handles canvas resize).
 */
function switchSection(sectionId) {
    // Update nav buttons
    document.querySelectorAll('.nav__btn').forEach(btn => {
        btn.classList.toggle('active', btn.dataset.section === sectionId);
    });

    // Show/hide sections
    document.querySelectorAll('.section').forEach(sec => {
        sec.classList.toggle('active', sec.id === sectionId);
    });

    // Re-render charts for the active section (canvas resize fix)
    const d = dashboardData;
    switch (sectionId) {
        case 'sentiment':
            if (d.sentimentDist?.length) renderSentimentPie(d.sentimentDist);
            if (d.sentimentTime?.length) renderSentimentTimeline(d.sentimentTime);
            if (d.hourlyActivity?.length) renderHourlyActivity(d.hourlyActivity);
            break;
        case 'hashtags':
            if (d.hashtags?.length) renderHashtagChart(d.hashtags);
            if (d.hashtags?.length) renderHashtagTable(d.hashtags);
            break;
        case 'keywords':
            if (d.keywords?.length) renderKeywordChart(d.keywords);
            if (d.positiveWords?.length && d.negativeWords?.length)
                renderWordTags(d.positiveWords, d.negativeWords);
            break;
        case 'analytics':
            if (d.hashtags?.length && d.keywords?.length)
                renderComparisonChart(d.hashtags, d.keywords);
            if (d.sentimentTime?.length) renderSpikes(d.sentimentTime);
            if (d.locations?.length) renderLocations(d.locations);
            break;
    }
}

// ─── Stats Bar Update ────────────────────────────────────────────────
function updateStatsBar(data) {
    const totalTweets = data.sentimentDist?.reduce((s, d) => s + d.count, 0) || 0;
    const totalHashtags = data.hashtags?.length || 0;
    const daysAnalyzed = data.sentimentTime?.length || 0;
    const locations = data.locations?.length || 0;

    document.getElementById('statTweets').textContent = formatNumber(totalTweets);
    document.getElementById('statHashtags').textContent = totalHashtags;
    document.getElementById('statDays').textContent = daysAnalyzed;
    document.getElementById('statLocations').textContent = locations;
}

// ─── Initialization ──────────────────────────────────────────────────

/**
 * Main initialization function.
 * Loads all CSV data, updates the stats bar, then renders the default section.
 */
async function initDashboard() {
    console.log('🚀 Loading dashboard data...');

    // Show loading state
    document.querySelectorAll('.card__body').forEach(el => {
        if (!el.querySelector('canvas') && !el.querySelector('table')) return;
    });

    // Load all CSV files
    await loadAllData();
    console.log('✓ Data loaded:', Object.keys(dashboardData).map(k =>
        `${k}: ${dashboardData[k].length} rows`
    ));

    // Update the stats bar
    updateStatsBar(dashboardData);

    // Render the default section (sentiment dashboard)
    switchSection('sentiment');
}

// ─── Event Listeners ─────────────────────────────────────────────────
document.addEventListener('DOMContentLoaded', () => {
    // Navigation click handlers
    document.querySelectorAll('.nav__btn').forEach(btn => {
        btn.addEventListener('click', () => switchSection(btn.dataset.section));
    });

    // Initialize dashboard
    initDashboard();
});
