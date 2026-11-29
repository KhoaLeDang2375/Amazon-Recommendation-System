import React, { useEffect, useRef, useState } from 'react';
import { BarChart3, Database, Layers, CheckCircle2, AlertCircle } from 'lucide-react';
import { api, formatNumber } from '../api';

const COHORT_LABELS = {
  history_0: 'Khách mới (0 SP)',
  history_1: 'Khách quen (1 SP)',
  history_2: 'Khách quen (2 SP)',
  history_3_4: 'Khách quen (3–4 SP)',
  history_5_plus: 'Khách quen (5+ SP)',
};

const KEY_MODELS = ['popularity', 'als', 'content', 'd2', 'tt2'];

export default function BenchmarkView({ category, warehouseHealth }) {
  const [overview, setOverview] = useState(null);
  const [catDetail, setCatDetail] = useState(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const categoryCacheRef = useRef({});

  useEffect(() => {
    let cancelled = false;
    api
      .benchmarkOverview()
      .then((ov) => {
        if (!cancelled) setOverview(ov);
      })
      .catch((err) => {
        if (!cancelled) setError(err.message);
      });
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    const cached = categoryCacheRef.current[category];
    if (cached) {
      setCatDetail(cached);
      setLoading(false);
      return;
    }
    let cancelled = false;
    setLoading(true);
    setError('');
    api
      .benchmarkCategory(category)
      .then((cat) => {
        categoryCacheRef.current[category] = cat;
        if (!cancelled) setCatDetail(cat);
      })
      .catch((err) => {
        if (!cancelled) setError(err.message);
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [category]);

  if (loading && !overview) {
    return (
      <div className="p-8 bg-white border border-[#E5DFD6] rounded-lg text-sm text-[#57534E]">
        Đang tải kết quả thực nghiệm và thống kê kho dữ liệu...
      </div>
    );
  }

  if (error) {
    return (
      <div className="p-4 bg-[#FEF2F2] border border-[#FECACA] rounded-lg text-xs text-[#B91C1C] flex items-center gap-2">
        <AlertCircle className="w-4 h-4" />
        <span>{error}</span>
      </div>
    );
  }

  const silver = overview?.silver_summary || {};
  const whCounts = warehouseHealth?.warehouse_counts || {};
  const warmBoard = catDetail?.warm_leaderboard || [];
  const concByModel = new Map((catDetail?.concentration || []).map((r) => [r.model_key, r]));
  const costByModel = new Map((catDetail?.system_cost || []).map((r) => [r.model_key, r]));

  const maxNdcg = Math.max(0.001, ...warmBoard.map((r) => Number(r['ndcg@10'] || 0)));

  const cohortRows = catDetail?.history_cohorts || [];
  const cohortOrder = ['history_0', 'history_1', 'history_2', 'history_3_4', 'history_5_plus'];
  const cohortGrid = cohortOrder.map((cohortKey) => {
    const entries = cohortRows.filter((r) => r.cohort === cohortKey);
    const queries = entries[0]?.queries || 0;
    const byModel = {};
    for (const m of KEY_MODELS) {
      const hit = entries.find((e) => e.model_key === m);
      byModel[m] = hit ? hit['ndcg@10'] : null;
    }
    return { cohortKey, label: COHORT_LABELS[cohortKey], queries, ...byModel };
  });

  const championMeta = warehouseHealth?.champions?.[category];

  return (
    <div className="space-y-6">
      {/* Medallion + PostgreSQL Serving Warehouse Summary */}
      <section className="bg-white border border-[#E5DFD6] rounded-lg p-5 space-y-4">
        <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-2">
          <h2 className="text-base font-bold text-[#18181B] flex items-center gap-2">
            <Database className="w-4 h-4 text-[#C2410C]" />
            Đối soát dữ liệu: HDFS Lakehouse → Kho phục vụ PostgreSQL
          </h2>
          <span className="font-mono-data text-xs text-[#57534E]">
            Giao thức kiểm thử: {overview?.protocol}
          </span>
        </div>

        <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 divide-y md:divide-y-0 md:divide-x divide-[#EFEAE2] border-t border-[#EFEAE2] pt-3">
          {[
            { label: 'Đánh giá thô (HDFS)', val: formatNumber(silver.raw_reviews), sub: '3 ngành JSONL' },
            { label: 'Đánh giá sạch tầng Silver', val: formatNumber(silver.silver_reviews_clean), sub: 'Không dòng lỗi' },
            { label: 'Sản phẩm trong Postgres', val: formatNumber(whCounts.items), sub: '100% tập ứng viên' },
            { label: 'Tài khoản phục vụ', val: formatNumber(whCounts.users), sub: 'Mẫu Amazon & Web' },
            { label: 'Đánh giá trong Postgres', val: formatNumber(whCounts.reviews), sub: 'Lịch sử, mẫu & mới' },
            { label: 'Danh sách gợi ý lưu sẵn', val: formatNumber(whCounts.recommendations), sub: 'Top-20 đã tính' },
          ].map((stat) => (
            <div key={stat.label} className="py-2 md:px-3 first:md:pl-0 last:md:pr-0">
              <p className="text-[11px] font-medium text-[#57534E]">{stat.label}</p>
              <p className="font-mono-data text-base font-bold text-[#18181B] mt-0.5">{stat.val}</p>
              <p className="text-[11px] text-[#57534E]">{stat.sub}</p>
            </div>
          ))}
        </div>
      </section>

      {/* 2-State Architecture Justification */}
      <section className="bg-white border border-[#E5DFD6] rounded-lg p-5 space-y-4">
        <div className="space-y-1">
          <h2 className="text-base font-bold text-[#18181B] flex items-center gap-2">
            <Layers className="w-4 h-4 text-[#C2410C]" />
            Cơ sở thực nghiệm cho kiến trúc 2 trạng thái (Khách mới &amp; Khách quen) — {catDetail?.display_name}
          </h2>
          <p className="text-xs text-[#57534E]">
            Bảng điểm <code className="font-mono-data">NDCG@10</code> trên tập kiểm thử nửa đầu 2022 cho thấy sự chênh lệch giữa các nhóm khách quen (từ 1 đến 5+ sản phẩm) là rất nhỏ; do đó hệ thống vận hành chỉ cần tách đúng 2 luồng: <strong>Khách mới dùng Popularity</strong> và <strong>Khách quen dùng mô hình vô địch của ngành ({championMeta?.short_name || 'Champion'})</strong>.
          </p>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse text-xs">
            <thead>
              <tr className="bg-[#FAF8F5] border-b border-[#E5DFD6] text-[#57534E]">
                <th className="py-2.5 px-4 font-semibold">Nhóm lịch sử mua hàng (Tập kiểm thử 2022)</th>
                <th className="py-2.5 px-4 font-semibold text-right">Số lượt truy vấn</th>
                <th className="py-2.5 px-4 font-semibold text-right">Popularity</th>
                <th className="py-2.5 px-4 font-semibold text-right">Implicit ALS</th>
                <th className="py-2.5 px-4 font-semibold text-right">Content (MiniLM)</th>
                <th className="py-2.5 px-4 font-semibold text-right">DeepFM D2</th>
                <th className="py-2.5 px-4 font-semibold text-right">Two-Tower TT2</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#EFEAE2]">
              {cohortGrid.map((row) => {
                const vals = KEY_MODELS.map((m) => row[m]).filter((v) => v != null);
                const bestVal = vals.length ? Math.max(...vals) : null;
                return (
                  <tr key={row.cohortKey} className="hover:bg-[#FAF8F5]">
                    <td className="py-2.5 px-4 font-semibold text-[#18181B]">
                      {row.label}
                      {row.cohortKey === 'history_0' && (
                        <span className="ml-2 px-1.5 py-0.5 text-[10px] rounded bg-[#FFFBEB] text-[#B45309] border border-[#FDE68A]">
                          Dùng Popularity
                        </span>
                      )}
                    </td>
                    <td className="py-2.5 px-4 font-mono-data text-right text-[#57534E]">
                      {formatNumber(row.queries)}
                    </td>
                    {KEY_MODELS.map((m) => {
                      const v = row[m];
                      const isBest = v != null && bestVal != null && Math.abs(v - bestVal) < 1e-9;
                      return (
                        <td
                          key={m}
                          className={`py-2.5 px-4 font-mono-data text-right ${
                            isBest ? 'font-bold text-[#047857] bg-[#ECFDF5]/60' : 'text-[#18181B]'
                          }`}
                        >
                          {v != null ? Number(v).toFixed(6) : '—'}
                        </td>
                      );
                    })}
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>

      {/* 10-Model Leaderboard + Popularity Collapse */}
      <section className="bg-white border border-[#E5DFD6] rounded-lg overflow-hidden">
        <div className="px-5 py-4 border-b border-[#EFEAE2] flex flex-col sm:flex-row sm:items-center justify-between gap-2">
          <div>
            <h2 className="text-base font-bold text-[#18181B] flex items-center gap-2">
              <BarChart3 className="w-4 h-4 text-[#C2410C]" />
              Bảng xếp hạng 10 mô hình &amp; độ đa dạng gợi ý (Khách quen · {catDetail?.display_name})
            </h2>
            <p className="text-xs text-[#57534E]">
              Cột số sản phẩm khác nhau cho thấy hiện tượng dồn cụm vào top phổ biến (Popularity Collapse) ở các mô hình thuần ID như <code className="font-mono-data">tt0</code> hay <code className="font-mono-data">ncf_id</code>, trong khi <code className="font-mono-data">als</code>, <code className="font-mono-data">content</code>, <code className="font-mono-data">d2</code>, <code className="font-mono-data">tt2</code> cá nhân hóa tốt hơn rõ rệt.
            </p>
          </div>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse text-xs">
            <thead>
              <tr className="bg-[#FAF8F5] border-b border-[#E5DFD6] text-[#57534E]">
                <th className="py-2.5 px-4 font-semibold">#</th>
                <th className="py-2.5 px-4 font-semibold">Thuật toán</th>
                <th className="py-2.5 px-4 font-semibold w-52">NDCG@10 (Khách quen)</th>
                <th className="py-2.5 px-4 font-semibold text-right">Recall@10</th>
                <th className="py-2.5 px-4 font-semibold text-right">Số SP khác nhau</th>
                <th className="py-2.5 px-4 font-semibold text-right">Tỷ trọng Top-10</th>
                <th className="py-2.5 px-4 font-semibold text-right">Chỉ số Gini</th>
                <th className="py-2.5 px-4 font-semibold text-right">Thời gian chấm điểm</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#EFEAE2]">
              {warmBoard.map((row, idx) => {
                const mk = row.model_key;
                const conc = concByModel.get(mk) || {};
                const cost = costByModel.get(mk) || {};
                const ndcg = Number(row['ndcg@10'] || 0);
                const widthPct = Math.max(2, (ndcg / maxNdcg) * 100);
                const isCollapsed = Number(conc.distinct_recommended_items || 0) <= 15 && mk !== 'popularity';
                const isChampion = championMeta?.model_key === mk;

                return (
                  <tr key={row.model} className="hover:bg-[#FAF8F5]">
                    <td className="py-2.5 px-4 font-mono-data text-[#57534E]">{idx + 1}</td>
                    <td className="py-2.5 px-4">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="font-semibold text-[#18181B]">{row.model_label}</span>
                        <span className="font-mono-data text-[11px] text-[#57534E]">({mk})</span>
                        {isChampion && (
                          <span className="px-1.5 py-0.5 text-[10px] font-semibold rounded bg-[#FFF7ED] text-[#9A3412] border border-[#FED7AA]">
                            Đang chạy trên Demo
                          </span>
                        )}
                        {row.significant_vs_popularity && Number(row.delta_ndcg10_vs_popularity) > 0 && (
                          <span className="px-1.5 py-0.5 text-[10px] font-semibold rounded bg-[#ECFDF5] text-[#047857] border border-[#A7F3D0]">
                            Vượt Popularity
                          </span>
                        )}
                      </div>
                    </td>
                    <td className="py-2.5 px-4">
                      <div className="flex items-center gap-2">
                        <span className="font-mono-data font-semibold text-[#18181B] w-16">
                          {ndcg.toFixed(6)}
                        </span>
                        <div className="flex-1 h-2 bg-[#EFEAE2] rounded-full overflow-hidden">
                          <div
                            className={`h-full rounded-full ${
                              idx === 0 ? 'bg-[#047857]' : 'bg-[#C2410C]'
                            }`}
                            style={{ width: `${widthPct}%` }}
                          />
                        </div>
                      </div>
                    </td>
                    <td className="py-2.5 px-4 font-mono-data text-right text-[#18181B]">
                      {Number(row['recall@10'] || 0).toFixed(6)}
                    </td>
                    <td
                      className={`py-2.5 px-4 font-mono-data text-right font-semibold ${
                        isCollapsed ? 'text-[#B91C1C]' : 'text-[#18181B]'
                      }`}
                    >
                      {formatNumber(conc.distinct_recommended_items)}
                    </td>
                    <td className="py-2.5 px-4 font-mono-data text-right text-[#57534E]">
                      {conc.top10_items_share != null ? `${(Number(conc.top10_items_share) * 100).toFixed(1)}%` : '—'}
                    </td>
                    <td className="py-2.5 px-4 font-mono-data text-right text-[#57534E]">
                      {conc.gini_index != null ? Number(conc.gini_index).toFixed(4) : '—'}
                    </td>
                    <td className="py-2.5 px-4 font-mono-data text-right text-[#57534E]">
                      {cost.score_seconds != null ? `${Number(cost.score_seconds).toFixed(2)}s` : '—'}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>

      {/* BLaIR Comparison */}
      <section className="bg-white border border-[#E5DFD6] rounded-lg p-5 space-y-3">
        <h2 className="text-base font-bold text-[#18181B]">
          Đối chiếu kết quả với bài báo tham khảo BLaIR (2403.03952v2)
        </h2>
        <div className="grid grid-cols-1 md:grid-cols-3 divide-y md:divide-y-0 md:divide-x divide-[#EFEAE2] border-t border-[#EFEAE2] pt-3">
          {(overview?.blair_comparison || []).map((item) => (
            <div key={item.category} className="py-2 md:px-4 first:md:pl-0 last:md:pr-0 space-y-2">
              <div className="flex items-center justify-between gap-2">
                <span className="text-xs font-bold text-[#18181B]">{item.category}</span>
                <span className="inline-flex items-center gap-1 px-2 py-0.5 text-[10px] font-semibold rounded bg-[#ECFDF5] text-[#047857]">
                  <CheckCircle2 className="w-3 h-3" />
                  {item.status}
                </span>
              </div>
              <p className="text-xs text-[#57534E]">
                <strong>BLaIR:</strong> {item.blair_reference}
              </p>
              <p className="text-xs text-[#18181B]">
                <strong>Đồ án:</strong> {item.project_result}
              </p>
            </div>
          ))}
        </div>
      </section>
    </div>
  );
}
