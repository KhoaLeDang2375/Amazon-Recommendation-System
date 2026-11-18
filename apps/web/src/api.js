const API_BASE = '/api';

async function request(path, options = {}) {
  let res;
  try {
    res = await fetch(`${API_BASE}${path}`, {
      headers: {
        'Content-Type': 'application/json',
        ...(options.headers || {}),
      },
      ...options,
    });
  } catch {
    throw new Error('Không thể kết nối tới máy chủ API. Vui lòng kiểm tra FastAPI backend đang chạy ở cổng 8000.');
  }

  const text = await res.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = { detail: text };
  }
  if (!res.ok) {
    if (data?.detail) {
      throw new Error(data.detail);
    }
    if ([500, 502, 503, 504].includes(res.status)) {
      throw new Error(
        `Không kết nối được tới FastAPI backend (${res.status}). Hãy kiểm tra uvicorn đang chạy ở cổng 8000 hoặc khởi động lại bằng Start-Demo.ps1.`,
      );
    }
    throw new Error(`Lỗi kết nối máy chủ (${res.status})`);
  }
  return data;
}

export const api = {
  health: () => request('/health'),
  categories: () => request('/categories'),
  items: ({ category, q = '', mainCategory = '', sort = 'popular', page = 1, pageSize = 18 }) => {
    const params = new URLSearchParams({
      category,
      q,
      main_category: mainCategory,
      sort,
      page: String(page),
      page_size: String(pageSize),
    });
    return request(`/items?${params.toString()}`);
  },
  itemDetail: (category, parentAsin) =>
    request(`/items/${encodeURIComponent(category)}/${encodeURIComponent(parentAsin)}`),
  users: ({ category, userType = 'all', limit = 120 }) => {
    const params = new URLSearchParams({
      category,
      user_type: userType,
      limit: String(limit),
    });
    return request(`/users?${params.toString()}`);
  },
  createUser: (category, personaLabel) =>
    request('/users/create', {
      method: 'POST',
      body: JSON.stringify({ category, persona_label: personaLabel || null }),
    }),
  resetSession: (category = null) =>
    request('/session/reset', {
      method: 'POST',
      body: JSON.stringify({ category }),
    }),
  recommendations: (category, userId, k = 12) =>
    request(`/recommendations/${encodeURIComponent(category)}/${encodeURIComponent(userId)}?k=${k}`),
  interact: (payload) =>
    request('/interactions', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  flumeStatus: () => request('/flume/status'),
  flumeFlush: () => request('/flume/flush', { method: 'POST' }),
  benchmarkOverview: () => request('/benchmark/overview'),
  benchmarkCategory: (category) => request(`/benchmark/${encodeURIComponent(category)}`),
};

export function formatNumber(val) {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return '—';
  return new Intl.NumberFormat('vi-VN').format(Number(val));
}

export function formatPrice(price, priceStatus) {
  if (price === null || price === undefined || priceStatus !== 'present') return null;
  return `$${Number(price).toFixed(2)}`;
}
