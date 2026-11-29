import React, { useEffect, useMemo, useState } from 'react';
import {
  UserPlus,
  RotateCcw,
  Search,
  Sparkles,
  Flame,
  Snowflake,
  Clock,
  Target,
  ChevronLeft,
  ChevronRight,
  GitCompare,
  Star,
  AlertCircle,
  CheckCircle2,
} from 'lucide-react';
import { api, formatNumber } from '../api';
import ProductCard from './ProductCard';
import ItemDetailDrawer from './ItemDetailDrawer';
import CustomSelect from './CustomSelect';

function pickDefaultUserForFilter(list, filterKey) {
  if (!list || list.length === 0) return null;
  if (filterKey === 'warm') {
    return list.find((u) => u.user_type === 'warm') || list[0];
  }
  return (
    list.find((u) => u.user_id.startsWith('demo_cold_')) ||
    list.find((u) => u.user_type === 'cold') ||
    list[0]
  );
}

export default function StorefrontView({ category, autoFlushFlume, onToggleAutoFlush, onEventsChanged }) {
  const [userFilter, setUserFilter] = useState('all');
  const [allUsers, setAllUsers] = useState([]);
  const [selection, setSelection] = useState(() => ({
    category,
    userId: `demo_cold_${category.toLowerCase()}`,
  }));
  const [recData, setRecData] = useState(null);
  const [loadingRec, setLoadingRec] = useState(false);

  const [compareBaseline, setCompareBaseline] = useState(false);
  const [transitionBanner, setTransitionBanner] = useState('');
  const [resetting, setResetting] = useState(false);
  const [busyAsin, setBusyAsin] = useState(null);
  const [error, setError] = useState('');

  // Catalog Explorer state
  const [query, setQuery] = useState('');
  const [searchInput, setSearchInput] = useState('');
  const [subCategory, setSubCategory] = useState('');
  const [sortBy, setSortBy] = useState('popular');
  const [page, setPage] = useState(1);
  const [catalogData, setCatalogData] = useState({ total: 0, items: [], subcategories: [] });
  const [loadingCatalog, setLoadingCatalog] = useState(false);

  const [drawerAsin, setDrawerAsin] = useState(null);

  const selectedUserId = selection.category === category ? selection.userId : '';

  const users = useMemo(() => {
    if (userFilter === 'all') return allUsers;
    return allUsers.filter((u) => u.user_type === userFilter);
  }, [allUsers, userFilter]);

  const loadUsers = async (preferUserId = null, targetCategory = category) => {
    try {
      const list = await api.users({ category: targetCategory, userType: 'all', limit: 200 });
      setAllUsers(list);
      if (preferUserId && list.some((u) => u.user_id === preferUserId)) {
        setSelection({ category: targetCategory, userId: preferUserId });
      } else if (list.length > 0 && !list.some((u) => u.user_id === selection.userId)) {
        const picked = pickDefaultUserForFilter(list, 'all');
        if (picked) setSelection({ category: targetCategory, userId: picked.user_id });
      }
      return list;
    } catch (err) {
      setError(err.message);
      return [];
    }
  };

  useEffect(() => {
    let cancelled = false;
    const defaultColdId = `demo_cold_${category.toLowerCase()}`;
    setPage(1);
    setSubCategory('');
    setQuery('');
    setSearchInput('');
    setTransitionBanner('');
    setCompareBaseline(false);
    setUserFilter('all');
    setSelection({ category, userId: defaultColdId });

    api
      .users({ category, userType: 'all', limit: 200 })
      .then((list) => {
        if (cancelled) return;
        setAllUsers(list);
        if (list.length > 0 && !list.some((u) => u.user_id === defaultColdId)) {
          const picked = pickDefaultUserForFilter(list, 'all');
          if (picked) setSelection({ category, userId: picked.user_id });
        }
      })
      .catch((err) => {
        if (!cancelled) setError(err.message);
      });

    return () => {
      cancelled = true;
    };
  }, [category]);

  useEffect(() => {
    if (selection.category !== category || !selection.userId) return;
    let cancelled = false;
    setLoadingRec(true);
    setError('');
    api
      .recommendations(category, selection.userId, 12)
      .then((data) => {
        if (!cancelled) setRecData(data);
      })
      .catch((err) => {
        if (!cancelled) setError(err.message);
      })
      .finally(() => {
        if (!cancelled) setLoadingRec(false);
      });
    return () => {
      cancelled = true;
    };
  }, [category, selection]);

  const handleSelectUserFilter = (nextFilter) => {
    setUserFilter(nextFilter);
    setTransitionBanner('');
    const nextList =
      nextFilter === 'all' ? allUsers : allUsers.filter((u) => u.user_type === nextFilter);
    if (nextList.length > 0 && !nextList.some((u) => u.user_id === selectedUserId)) {
      const picked = pickDefaultUserForFilter(nextList, nextFilter);
      if (picked) {
        setSelection({ category, userId: picked.user_id });
      }
    }
  };

  useEffect(() => {
    let cancelled = false;
    setLoadingCatalog(true);
    api
      .items({ category, q: query, mainCategory: subCategory, sort: sortBy, page, pageSize: 12 })
      .then((data) => {
        if (!cancelled) setCatalogData(data);
      })
      .catch((err) => {
        if (!cancelled) setError(err.message);
      })
      .finally(() => {
        if (!cancelled) setLoadingCatalog(false);
      });
    return () => {
      cancelled = true;
    };
  }, [category, query, subCategory, sortBy, page]);

  const handleCreateColdUser = async () => {
    setError('');
    setTransitionBanner('');
    try {
      const created = await api.createUser(category);
      setRecData(created);
      setUserFilter('all');
      setSelection({ category, userId: created.user.user_id });
      await loadUsers(created.user.user_id, category);
    } catch (err) {
      setError(err.message);
    }
  };

  const handleResetDemo = async () => {
    setResetting(true);
    setError('');
    try {
      const res = await api.resetSession(null);
      setUserFilter('all');
      setCompareBaseline(false);
      const defaultColdId = `demo_cold_${category.toLowerCase()}`;
      setSelection({ category, userId: defaultColdId });
      await loadUsers(defaultColdId, category);
      const fresh = await api.recommendations(category, defaultColdId, 12);
      setRecData(fresh);
      setTransitionBanner(res.message);
      if (onEventsChanged) onEventsChanged();
    } catch (err) {
      setError(err.message);
    } finally {
      setResetting(false);
    }
  };

  const applyInteractionResponse = async (data) => {
    setRecData(data);
    setAllUsers((prev) =>
      prev.map((u) => (u.user_id === data.user.user_id ? data.user : u))
    );
    if (userFilter !== 'all' && data.user.user_type !== userFilter) {
      setUserFilter('all');
    }
    if (data.transitioned_cold_to_warm) {
      setTransitionBanner(
        `Khách hàng ${data.user.user_id} vừa chuyển từ trạng thái Khách mới (Cold-Start) sang Khách quen (Warm-Start) với ${data.user.history_count} sản phẩm đã tương tác. Danh sách đề xuất cá nhân hóa vừa được cập nhật trong ${data.latency_ms} ms.`
      );
    } else {
      setTransitionBanner('');
    }
    await loadUsers(data.user.user_id, category);
    if (onEventsChanged) onEventsChanged();
  };

  const handleQuickInteract = async (parentAsin, eventType, rating) => {
    if (!recData?.user) return;
    setBusyAsin(parentAsin);
    setError('');
    try {
      const updated = await api.interact({
        category,
        user_id: recData.user.user_id,
        parent_asin: parentAsin,
        event_type: eventType,
        rating,
        auto_flush_flume: autoFlushFlume,
      });
      await applyInteractionResponse(updated);
    } catch (err) {
      setError(err.message);
    } finally {
      setBusyAsin(null);
    }
  };

  const activeUser = recData?.user;
  const isWarm = activeUser?.user_type === 'warm';
  const totalPages = Math.max(1, Math.ceil((catalogData.total || 0) / 12));
  const championShort = recData?.champion_model?.short_name || 'Mô hình cá nhân hóa';

  return (
    <div className="space-y-8">
      {/* Control Strip: User Selection + 2-State Routing Status */}
      <section className="bg-white border border-[#E5DFD6] rounded-lg p-5 space-y-3.5">
        {/* Band 1: Account Filter Tabs + Actions + Auto-Flush */}
        <div className="flex flex-col xl:flex-row xl:items-center justify-between gap-3">
          <div className="inline-flex flex-wrap items-center rounded-md border border-[#D6CEC2] bg-[#FAF8F5] p-0.5 self-start">
            {[
              { key: 'all', label: 'Tất cả tài khoản' },
              { key: 'cold', label: 'Khách mới (chưa mua)' },
              { key: 'warm', label: 'Khách quen (có lịch sử)' },
            ].map((tab) => (
              <button
                key={tab.key}
                type="button"
                onClick={() => handleSelectUserFilter(tab.key)}
                className={`px-3 py-1.5 text-xs font-semibold rounded whitespace-nowrap cursor-pointer transition-colors ${
                  userFilter === tab.key
                    ? 'bg-[#18181B] text-white'
                    : 'text-[#57534E] hover:text-[#18181B]'
                }`}
              >
                {tab.label}
              </button>
            ))}
          </div>

          <div className="flex flex-wrap items-center gap-2.5">
            <button
              type="button"
              onClick={handleCreateColdUser}
              className="btn-step whitespace-nowrap shrink-0 inline-flex items-center gap-1.5 px-3.5 py-2 text-xs font-semibold rounded-md bg-[#C2410C] text-white hover:bg-[#9A3412] cursor-pointer"
            >
              <UserPlus className="w-3.5 h-3.5 shrink-0" />
              Tạo khách hàng mới
            </button>

            <button
              type="button"
              disabled={resetting}
              onClick={handleResetDemo}
              className="btn-step whitespace-nowrap shrink-0 inline-flex items-center gap-1.5 px-3 py-2 text-xs font-medium rounded-md border border-[#D6CEC2] bg-white text-[#18181B] hover:bg-[#F3EFEA] cursor-pointer disabled:opacity-50"
              title="Xóa các tương tác thử nghiệm trên Web để quay về trạng thái ban đầu"
            >
              <RotateCcw className={`w-3.5 h-3.5 shrink-0 ${resetting ? 'animate-spin' : ''}`} />
              {resetting ? 'Đang đặt lại...' : 'Đặt lại phiên thử nghiệm'}
            </button>

            <label className="whitespace-nowrap shrink-0 inline-flex items-center gap-2 text-xs text-[#57534E] cursor-pointer select-none pl-1">
              <input
                type="checkbox"
                checked={autoFlushFlume}
                onChange={(e) => onToggleAutoFlush(e.target.checked)}
                className="rounded border-[#D6CEC2] accent-[#C2410C]"
              />
              Tự động gửi sự kiện sang Flume ngay sau mỗi thao tác
            </label>
          </div>
        </div>

        {/* Band 2: Full-width Customer Profile Selector */}
        <div className="flex flex-col sm:flex-row sm:items-center gap-2 pt-0.5">
          <label
            htmlFor="user-profile-select"
            className="text-xs font-semibold text-[#57534E] shrink-0 whitespace-nowrap"
          >
            Hồ sơ khách hàng:
          </label>
          <CustomSelect
            id="user-profile-select"
            value={selectedUserId}
            onChange={(val) => {
              setTransitionBanner('');
              setSelection({ category, userId: val });
            }}
            ariaLabel="Chọn hồ sơ khách hàng"
            className="w-full sm:flex-1 min-w-0"
            menuClassName="w-full"
            options={users.map((u) => ({
              value: u.user_id,
              label: `${u.is_app_user ? '[Web] ' : '[Amazon] '}${u.persona_label || u.user_id}`,
            }))}
          />
        </div>

        {/* Band 3: Active 2-State & Algorithm Readout */}
        {recData && (
          <div className="pt-3 border-t border-[#EFEAE2] flex flex-col lg:flex-row lg:items-center justify-between gap-3">
            <div className="flex flex-wrap items-center gap-2 min-w-0">
              {isWarm ? (
                <span className="whitespace-nowrap inline-flex items-center gap-1.5 px-3 py-1 rounded-md text-xs font-bold bg-[#ECFDF5] text-[#047857] border border-[#A7F3D0]">
                  <Flame className="w-3.5 h-3.5 shrink-0" />
                  KHÁCH QUEN (WARM-START) · Đã tương tác {activeUser.history_count} sản phẩm
                </span>
              ) : (
                <span className="whitespace-nowrap inline-flex items-center gap-1.5 px-3 py-1 rounded-md text-xs font-bold bg-[#FFFBEB] text-[#B45309] border border-[#FDE68A]">
                  <Snowflake className="w-3.5 h-3.5 shrink-0" />
                  KHÁCH MỚI (COLD-START) · Chưa có tương tác
                </span>
              )}

              <span className="text-xs font-medium text-[#18181B]">
                Thuật toán đang phục vụ: <span className="font-semibold">{recData.algorithm_label}</span>
              </span>

              {recData.hits_in_top10 > 0 && (
                <span className="whitespace-nowrap inline-flex items-center gap-1 px-2.5 py-1 rounded-md text-xs font-semibold bg-[#ECFDF5] text-[#047857] border border-[#A7F3D0] tabular-nums">
                  <Target className="w-3.5 h-3.5 shrink-0" />
                  Đoán trúng {recData.hits_in_top10} sản phẩm khách sẽ mua trong năm 2022
                </span>
              )}
            </div>

            <div className="shrink-0 flex items-center gap-2.5 whitespace-nowrap text-xs text-[#57534E]">
              {loadingRec && (
                <span className="text-[11px] font-medium text-[#C2410C]">Đang cập nhật...</span>
              )}
              <span className="inline-flex items-center gap-1 font-mono-data whitespace-nowrap">
                <Clock className="w-3.5 h-3.5 shrink-0" />
                {recData.latency_ms} ms
              </span>
              {isWarm && (
                <button
                  type="button"
                  onClick={() => setCompareBaseline((v) => !v)}
                  className={`btn-step whitespace-nowrap shrink-0 inline-flex items-center gap-1.5 px-3 py-1.5 rounded-md border text-xs font-medium cursor-pointer ${
                    compareBaseline
                      ? 'bg-[#18181B] text-white border-[#18181B]'
                      : 'bg-[#FAF8F5] text-[#18181B] border-[#D6CEC2] hover:bg-[#F3EFEA]'
                  }`}
                >
                  <GitCompare className="w-3.5 h-3.5 shrink-0" />
                  {compareBaseline ? 'Ẩn bảng so sánh' : 'So sánh với đề xuất phổ biến'}
                </button>
              )}
            </div>
          </div>
        )}

        {transitionBanner && (
          <div className="flex items-center gap-2.5 px-3.5 py-2.5 rounded-md bg-[#ECFDF5] border border-[#A7F3D0] text-xs font-medium text-[#065F46]">
            <CheckCircle2 className="w-4 h-4 shrink-0 text-[#047857]" />
            <span>{transitionBanner}</span>
          </div>
        )}

        {error && (
          <div className="flex items-center gap-2 px-3.5 py-2.5 rounded-md bg-[#FEF2F2] border border-[#FECACA] text-xs text-[#B91C1C]">
            <AlertCircle className="w-4 h-4 shrink-0" />
            <span>{error}</span>
          </div>
        )}
      </section>

      {/* History & Test Target Strip */}
      {recData && (recData.history?.length > 0 || recData.test_targets?.length > 0) && (
        <section
          className={`grid grid-cols-1 lg:grid-cols-2 gap-5 transition-opacity duration-150 ${
            loadingRec ? 'opacity-60 pointer-events-none' : ''
          }`}
        >
          <div className="bg-white border border-[#E5DFD6] rounded-lg p-4 space-y-2.5">
            <div className="flex items-center justify-between pb-2 border-b border-[#EFEAE2]">
              <h2 className="text-sm font-bold text-[#18181B]">
                Sản phẩm khách hàng đã tương tác ({recData.history.length})
              </h2>
              <span className="text-xs text-[#57534E]">Cơ sở để thuật toán học sở thích</span>
            </div>
            <div className="divide-y divide-[#EFEAE2] max-h-56 overflow-y-auto pr-1">
              {recData.history.map((h) => (
                <div
                  key={h.event_id}
                  onClick={() => setDrawerAsin(h.parent_asin)}
                  className="flex items-center justify-between gap-3 py-2.5 px-1 hover:bg-[#FAF8F5] cursor-pointer"
                >
                  <div className="min-w-0 flex-1">
                    <p className="text-xs font-semibold text-[#18181B] truncate">
                      {h.item_title || h.parent_asin}
                    </p>
                    <p className="font-mono-data text-[11px] text-[#57534E]">
                      {h.parent_asin} · {h.data_split === 'web_live' ? 'Vừa tương tác trên Web' : 'Lịch sử trước 2022'}
                    </p>
                  </div>
                  <div className="shrink-0 flex items-center gap-1.5">
                    {h.rating != null && (
                      <span
                        className={`font-mono-data px-2 py-0.5 text-xs font-semibold rounded inline-flex items-center gap-0.5 ${
                          h.rating <= 2
                            ? 'bg-[#FEF2F2] text-[#B91C1C]'
                            : 'bg-[#FAF8F5] text-[#18181B]'
                        }`}
                      >
                        {Number(h.rating).toFixed(0)}
                        <Star className="w-3 h-3 fill-current" />
                      </span>
                    )}
                  </div>
                </div>
              ))}
            </div>
          </div>

          <div className="bg-white border border-[#E5DFD6] rounded-lg p-4 space-y-2.5">
            <div className="flex items-center justify-between pb-2 border-b border-[#EFEAE2]">
              <h2 className="text-sm font-bold text-[#18181B]">
                Sản phẩm khách thực sự mua trong nửa đầu 2022 ({recData.test_targets?.length || 0})
              </h2>
              <span className="text-xs text-[#57534E]">Dữ liệu kiểm chứng độc lập</span>
            </div>
            {recData.test_targets?.length > 0 ? (
              <div className="divide-y divide-[#EFEAE2] max-h-56 overflow-y-auto pr-1">
                {recData.test_targets.map((t, idx) => (
                  <div
                    key={`${t.parent_asin}-${idx}`}
                    onClick={() => setDrawerAsin(t.parent_asin)}
                    className="flex items-center justify-between gap-3 py-2.5 px-1 hover:bg-[#FAF8F5] cursor-pointer"
                  >
                    <div className="min-w-0 flex-1">
                      <p className="text-xs font-semibold text-[#18181B] truncate">
                        {t.item_title || t.parent_asin}
                      </p>
                      <p className="font-mono-data text-[11px] text-[#57534E]">
                        {t.parent_asin} · Ngày mua: {new Date(t.event_time).toLocaleDateString('vi-VN')}
                      </p>
                    </div>
                    {t.rating != null && (
                      <span className="font-mono-data px-2 py-0.5 text-xs font-semibold rounded bg-[#FAF8F5] text-[#18181B] inline-flex items-center gap-0.5">
                        {Number(t.rating).toFixed(0)}
                        <Star className="w-3 h-3 fill-[#D97706] text-[#D97706]" />
                      </span>
                    )}
                  </div>
                ))}
              </div>
            ) : (
              <p className="text-xs text-[#57534E] py-6 text-center">
                Đây là tài khoản tạo trực tiếp trên Web nên chưa có dữ liệu mua hàng trong năm 2022 để đối chiếu.
              </p>
            )}
          </div>
        </section>
      )}

      {/* Top-K Recommendations */}
      <section className="space-y-4">
        <div className="flex flex-col sm:flex-row sm:items-end justify-between gap-2">
          <div>
            <h2 className="text-lg font-bold text-[#18181B] flex items-center gap-2">
              <Sparkles className="w-4 h-4 text-[#C2410C]" />
              Đề xuất 12 sản phẩm phù hợp nhất cho khách hàng
            </h2>
            <p className="text-xs text-[#57534E]">
              {isWarm
                ? `Danh sách được xếp hạng bằng mô hình ${championShort} của ngành này. Bạn có thể bấm "Thích 5★" hoặc "Mua thử" trên sản phẩm khác để xem gợi ý thay đổi ngay lập tức.`
                : 'Vì khách hàng chưa có lịch sử tương tác nào, hệ thống tạm đề xuất các sản phẩm bán chạy nhất. Hãy bấm "Thích 5★" hoặc "Mua thử" một sản phẩm bất kỳ để chuyển ngay sang chế độ gợi ý cá nhân hóa.'}
            </p>
          </div>
        </div>

        {loadingRec && !recData ? (
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
            {Array.from({ length: 4 }).map((_, i) => (
              <div key={i} className="h-72 rounded-lg bg-[#F3EFEA] border border-[#E5DFD6] animate-pulse" />
            ))}
          </div>
        ) : compareBaseline && isWarm && recData ? (
          <div
            className={`grid grid-cols-1 xl:grid-cols-2 gap-6 transition-opacity duration-150 ${
              loadingRec ? 'opacity-60 pointer-events-none' : ''
            }`}
          >
            <div className="space-y-3">
              <h3 className="text-sm font-bold text-[#047857]">
                Đề xuất cá nhân hóa ({championShort})
              </h3>
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3.5">
                {recData.recommendations.slice(0, 8).map((item) => (
                  <ProductCard
                    key={`warm-${item.parent_asin}`}
                    item={item}
                    rank={item.rank}
                    showReason
                    busyAsin={busyAsin}
                    onOpenDetail={setDrawerAsin}
                    onQuickInteract={handleQuickInteract}
                  />
                ))}
              </div>
            </div>
            <div className="space-y-3">
              <h3 className="text-sm font-bold text-[#B45309]">
                Đề xuất theo độ phổ biến chung (Popularity)
              </h3>
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3.5">
                {recData.popularity_baseline.slice(0, 8).map((item) => (
                  <ProductCard
                    key={`pop-${item.parent_asin}`}
                    item={item}
                    rank={item.rank}
                    showReason
                    busyAsin={busyAsin}
                    onOpenDetail={setDrawerAsin}
                    onQuickInteract={handleQuickInteract}
                  />
                ))}
              </div>
            </div>
          </div>
        ) : (
          <div
            className={`grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 gap-4 transition-opacity duration-150 ${
              loadingRec ? 'opacity-60 pointer-events-none' : ''
            }`}
          >
            {(recData?.recommendations || []).map((item) => (
              <ProductCard
                key={item.parent_asin}
                item={item}
                rank={item.rank}
                showReason
                busyAsin={busyAsin}
                onOpenDetail={setDrawerAsin}
                onQuickInteract={handleQuickInteract}
              />
            ))}
          </div>
        )}
      </section>

      {/* Full Catalog Explorer */}
      <section className="pt-6 border-t border-[#E5DFD6] space-y-4">
        <div className="flex flex-col md:flex-row md:items-center justify-between gap-3">
          <div>
            <h2 className="text-lg font-bold text-[#18181B]">
              Khám phá toàn bộ danh mục sản phẩm
            </h2>
            <p className="text-xs text-[#57534E] tabular-nums">
              {formatNumber(catalogData.total)} sản phẩm trong kho dữ liệu PostgreSQL · Trang {page} / {formatNumber(totalPages)}
            </p>
          </div>

          <form
            onSubmit={(e) => {
              e.preventDefault();
              setPage(1);
              setQuery(searchInput);
            }}
            className="flex flex-wrap items-center gap-2"
          >
            <div className="relative">
              <Search className="w-3.5 h-3.5 text-[#57534E] absolute left-3 top-1/2 -translate-y-1/2" />
              <input
                type="text"
                value={searchInput}
                onChange={(e) => setSearchInput(e.target.value)}
                placeholder="Nhập tên sản phẩm, thương hiệu hoặc mã ASIN..."
                className="pl-8 pr-3 h-9 text-xs bg-white border border-[#D6CEC2] rounded-lg text-[#18181B] w-72"
              />
            </div>
            <button
              type="submit"
              className="btn-step px-3.5 h-9 text-xs font-semibold rounded-lg bg-[#18181B] text-white hover:bg-[#27272A] cursor-pointer"
            >
              Tìm kiếm
            </button>
            <CustomSelect
              value={sortBy}
              onChange={(val) => {
                setPage(1);
                setSortBy(val);
              }}
              ariaLabel="Sắp xếp sản phẩm"
              align="right"
              className="w-52"
              triggerClassName="bg-white"
              options={[
                { value: 'popular', label: 'Phổ biến nhất' },
                { value: 'rating', label: 'Điểm đánh giá cao nhất' },
                { value: 'reviews', label: 'Nhiều lượt đánh giá nhất' },
              ]}
            />
          </form>
        </div>

        {catalogData.subcategories?.length > 0 && (
          <div className="flex flex-wrap gap-1.5">
            <button
              type="button"
              onClick={() => {
                setPage(1);
                setSubCategory('');
              }}
              className={`px-2.5 py-1 text-xs rounded border cursor-pointer ${
                subCategory === ''
                  ? 'bg-[#18181B] text-white border-[#18181B]'
                  : 'bg-white text-[#57534E] border-[#E5DFD6] hover:bg-[#F3EFEA]'
              }`}
            >
              Tất cả nhóm hàng
            </button>
            {catalogData.subcategories.slice(0, 8).map((sc) => (
              <button
                key={sc.main_category}
                type="button"
                onClick={() => {
                  setPage(1);
                  setSubCategory(sc.main_category);
                }}
                className={`px-2.5 py-1 text-xs rounded border cursor-pointer tabular-nums ${
                  subCategory === sc.main_category
                    ? 'bg-[#18181B] text-white border-[#18181B]'
                    : 'bg-white text-[#57534E] border-[#E5DFD6] hover:bg-[#F3EFEA]'
                }`}
              >
                {sc.main_category} ({formatNumber(sc.cnt)})
              </button>
            ))}
          </div>
        )}

        {loadingCatalog && catalogData.items.length === 0 ? (
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
            {Array.from({ length: 4 }).map((_, i) => (
              <div key={i} className="h-72 rounded-lg bg-[#F3EFEA] border border-[#E5DFD6] animate-pulse" />
            ))}
          </div>
        ) : (
          <div
            className={`grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 gap-4 transition-opacity duration-150 ${
              loadingCatalog ? 'opacity-60 pointer-events-none' : ''
            }`}
          >
            {catalogData.items.map((item) => (
              <ProductCard
                key={`cat-${item.parent_asin}`}
                item={item}
                busyAsin={busyAsin}
                onOpenDetail={setDrawerAsin}
                onQuickInteract={handleQuickInteract}
              />
            ))}
          </div>
        )}

        <div className="flex items-center justify-between pt-2">
          <button
            type="button"
            disabled={page <= 1}
            onClick={() => setPage((p) => Math.max(1, p - 1))}
            className="btn-step inline-flex items-center gap-1 px-3 py-1.5 text-xs font-medium rounded bg-white border border-[#D6CEC2] text-[#18181B] hover:bg-[#F3EFEA] disabled:opacity-40 cursor-pointer"
          >
            <ChevronLeft className="w-3.5 h-3.5" />
            Trang trước
          </button>
          <span className="font-mono-data text-xs text-[#57534E]">
            Trang {page} / {formatNumber(totalPages)}
          </span>
          <button
            type="button"
            disabled={page >= totalPages}
            onClick={() => setPage((p) => Math.min(totalPages, p + 1))}
            className="btn-step inline-flex items-center gap-1 px-3 py-1.5 text-xs font-medium rounded bg-white border border-[#D6CEC2] text-[#18181B] hover:bg-[#F3EFEA] disabled:opacity-40 cursor-pointer"
          >
            Trang sau
            <ChevronRight className="w-3.5 h-3.5" />
          </button>
        </div>
      </section>

      <ItemDetailDrawer
        category={category}
        parentAsin={drawerAsin}
        activeUser={activeUser}
        autoFlushFlume={autoFlushFlume}
        onClose={() => setDrawerAsin(null)}
        onInteractionApplied={applyInteractionResponse}
        onSelectSimilar={(asin) => setDrawerAsin(asin)}
      />
    </div>
  );
}
