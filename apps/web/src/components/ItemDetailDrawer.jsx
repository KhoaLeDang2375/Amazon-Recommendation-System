import React, { useEffect, useState } from 'react';
import { X, Star, Package, Send, ShoppingBag, Eye, MessageSquare, AlertTriangle } from 'lucide-react';
import { api, formatNumber, formatPrice } from '../api';

export default function ItemDetailDrawer({
  category,
  parentAsin,
  activeUser,
  autoFlushFlume,
  onClose,
  onInteractionApplied,
  onSelectSimilar,
}) {
  const [detail, setDetail] = useState(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');

  const [eventType, setEventType] = useState('rate');
  const [rating, setRating] = useState(5);
  const [reviewTitle, setReviewTitle] = useState('');
  const [reviewText, setReviewText] = useState('');
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    if (!parentAsin || !category) return;
    let cancelled = false;
    setLoading(true);
    setError('');
    api
      .itemDetail(category, parentAsin)
      .then((data) => {
        if (!cancelled) setDetail(data);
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
  }, [category, parentAsin]);

  if (!parentAsin) return null;

  const handleSubmit = async (e) => {
    e.preventDefault();
    if (!activeUser) return;
    setSubmitting(true);
    setError('');
    try {
      const payload = {
        category,
        user_id: activeUser.user_id,
        parent_asin: parentAsin,
        event_type: eventType,
        rating: eventType === 'view' ? null : rating,
        review_title: reviewTitle.trim() || null,
        review_text: reviewText.trim() || null,
        auto_flush_flume: autoFlushFlume,
      };
      const updated = await api.interact(payload);
      onInteractionApplied(updated);
      const refreshed = await api.itemDetail(category, parentAsin);
      setDetail(refreshed);
      setReviewTitle('');
      setReviewText('');
    } catch (err) {
      setError(err.message);
    } finally {
      setSubmitting(false);
    }
  };

  const item = detail?.item;
  const priceText = item ? formatPrice(item.price, item.price_status) : null;

  return (
    <div className="fixed inset-0 z-50 flex justify-end bg-black/35">
      <div
        className="w-full max-w-2xl h-full bg-[#FAF8F5] border-l border-[#D6CEC2] shadow-2xl flex flex-col overflow-hidden"
        role="dialog"
        aria-modal="true"
        aria-label="Chi tiết sản phẩm và ghi nhận tương tác"
      >
        <div className="px-6 py-4 bg-white border-b border-[#E5DFD6] flex items-center justify-between gap-4">
          <div className="min-w-0">
            <h2 className="text-base font-bold text-[#18181B] truncate">
              {item ? item.title : `Đang tải sản phẩm ${parentAsin}...`}
            </h2>
            <p className="font-mono-data text-xs text-[#57534E]">
              {category} · Mã sản phẩm: {parentAsin}
            </p>
          </div>
          <button
            type="button"
            onClick={onClose}
            className="p-2 rounded border border-[#E5DFD6] bg-white text-[#57534E] hover:text-[#18181B] hover:bg-[#F3EFEA] cursor-pointer"
            aria-label="Đóng chi tiết sản phẩm"
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        <div className="flex-1 overflow-y-auto p-6 space-y-6">
          {loading && (
            <div className="p-6 bg-white border border-[#E5DFD6] rounded-lg text-sm text-[#57534E]">
              Đang tải thông tin sản phẩm từ kho dữ liệu PostgreSQL...
            </div>
          )}

          {error && (
            <div className="p-4 bg-[#FEF2F2] border border-[#FECACA] rounded-lg text-sm text-[#B91C1C]">
              {error}
            </div>
          )}

          {item && (
            <>
              <div className="grid grid-cols-1 sm:grid-cols-[180px_1fr] gap-5 bg-white border border-[#E5DFD6] rounded-lg p-4">
                <div className="h-44 flex items-center justify-center bg-white border border-[#EFEAE2] rounded p-3">
                  {item.image_url ? (
                    <img
                      src={item.image_url}
                      alt={item.title}
                      className="max-h-36 max-w-full object-contain"
                    />
                  ) : (
                    <Package className="w-10 h-10 text-[#A89E8E]" />
                  )}
                </div>

                <div className="space-y-2.5">
                  <div className="flex flex-wrap items-center gap-2 text-xs">
                    {item.main_category && (
                      <span className="px-2 py-0.5 rounded bg-[#F3EFEA] text-[#57534E] border border-[#E5DFD6]">
                        {item.main_category}
                      </span>
                    )}
                    {item.store && (
                      <span className="px-2 py-0.5 rounded bg-white text-[#18181B] border border-[#E5DFD6]">
                        {item.store}
                      </span>
                    )}
                    {item.popularity_rank && (
                      <span className="font-mono-data px-2 py-0.5 rounded bg-[#FFF7ED] text-[#9A3412] border border-[#FED7AA]">
                        Hạng phổ biến #{formatNumber(item.popularity_rank)}
                      </span>
                    )}
                  </div>

                  <div className="flex items-center gap-4 pt-1">
                    <div className="flex items-center gap-1.5 text-sm">
                      <Star className="w-4 h-4 fill-[#D97706] text-[#D97706]" />
                      <span className="font-mono-data font-bold">
                        {item.average_rating != null ? Number(item.average_rating).toFixed(2) : '—'}
                      </span>
                      <span className="text-[#57534E] text-xs tabular-nums">
                        ({formatNumber(item.rating_number || 0)} lượt đánh giá)
                      </span>
                    </div>
                    {priceText && (
                      <span className="font-mono-data text-base font-bold text-[#18181B]">
                        {priceText}{' '}
                        <span className="text-[11px] font-normal text-[#57534E]">(dữ liệu năm 2023)</span>
                      </span>
                    )}
                  </div>

                  {item.description && (
                    <p className="text-xs text-[#57534E] leading-relaxed whitespace-pre-line max-h-36 overflow-y-auto pr-1">
                      {item.description}
                    </p>
                  )}
                </div>
              </div>

              <form
                onSubmit={handleSubmit}
                className="bg-white border border-[#E5DFD6] rounded-lg p-5 space-y-4"
              >
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <h3 className="text-sm font-bold text-[#18181B]">
                    Gửi tương tác cho tài khoản: <span className="font-mono-data text-[#C2410C]">{activeUser?.user_id}</span>
                  </h3>
                  <span
                    className={`px-2 py-0.5 text-xs font-semibold rounded border ${
                      activeUser?.user_type === 'warm'
                        ? 'bg-[#ECFDF5] text-[#047857] border-[#A7F3D0]'
                        : 'bg-[#FFFBEB] text-[#B45309] border-[#FDE68A]'
                    }`}
                  >
                    {activeUser?.user_type === 'warm'
                      ? `Khách quen (đã tương tác ${activeUser.history_count} SP)`
                      : 'Khách mới (chưa có tương tác)'}
                  </span>
                </div>

                <div className="flex flex-wrap gap-2">
                  {[
                    { key: 'rate', label: 'Đánh giá & bình luận', icon: MessageSquare },
                    { key: 'buy_sim', label: 'Mua thử sản phẩm', icon: ShoppingBag },
                    { key: 'view', label: 'Chỉ xem chi tiết', icon: Eye },
                  ].map((opt) => {
                    const Icon = opt.icon;
                    const active = eventType === opt.key;
                    return (
                      <button
                        key={opt.key}
                        type="button"
                        onClick={() => setEventType(opt.key)}
                        className={`btn-step inline-flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium rounded border cursor-pointer ${
                          active
                            ? 'bg-[#18181B] text-white border-[#18181B]'
                            : 'bg-[#FAF8F5] text-[#57534E] border-[#E5DFD6] hover:bg-[#F3EFEA]'
                        }`}
                      >
                        <Icon className="w-3.5 h-3.5" />
                        {opt.label}
                      </button>
                    );
                  })}
                </div>

                {eventType !== 'view' && (
                  <div className="space-y-2">
                    <div className="flex items-center gap-2">
                      <span className="text-xs font-medium text-[#57534E]">Mức đánh giá:</span>
                      <div className="flex items-center gap-1">
                        {[1, 2, 3, 4, 5].map((star) => (
                          <button
                            key={star}
                            type="button"
                            onClick={() => setRating(star)}
                            className={`px-2 py-1 rounded border text-xs font-mono-data font-semibold inline-flex items-center gap-1 cursor-pointer ${
                              rating === star
                                ? star <= 2
                                  ? 'bg-[#FEF2F2] border-[#FCA5A5] text-[#B91C1C]'
                                  : 'bg-[#FFF7ED] border-[#FDBA74] text-[#9A3412]'
                                : 'bg-white border-[#E5DFD6] text-[#57534E]'
                            }`}
                          >
                            {star}
                            <Star
                              className={`w-3 h-3 ${
                                star <= rating
                                  ? rating <= 2
                                    ? 'fill-[#DC2626] text-[#DC2626]'
                                    : 'fill-[#D97706] text-[#D97706]'
                                  : 'text-[#D6CEC2]'
                              }`}
                            />
                          </button>
                        ))}
                      </div>
                    </div>

                    {rating <= 2 && (
                      <div className="flex items-start gap-2 p-2.5 rounded bg-[#FEF2F2] border border-[#FECACA] text-xs text-[#B91C1C]">
                        <AlertTriangle className="w-4 h-4 shrink-0 mt-0.5" />
                        <span>
                          Lưu ý: Đánh giá {rating} sao thể hiện sự không hài lòng; hệ thống sẽ loại sản phẩm này khỏi danh sách đề xuất thay vì xem là sở thích của khách hàng.
                        </span>
                      </div>
                    )}

                    <input
                      type="text"
                      value={reviewTitle}
                      onChange={(e) => setReviewTitle(e.target.value)}
                      placeholder="Tiêu đề nhận xét ngắn (không bắt buộc)..."
                      className="w-full px-3 py-2 text-xs bg-[#FAF8F5] border border-[#D6CEC2] rounded text-[#18181B]"
                    />
                    <textarea
                      rows={2}
                      value={reviewText}
                      onChange={(e) => setReviewText(e.target.value)}
                      placeholder="Cảm nhận của bạn về sản phẩm (không bắt buộc)..."
                      className="w-full px-3 py-2 text-xs bg-[#FAF8F5] border border-[#D6CEC2] rounded text-[#18181B]"
                    />
                  </div>
                )}

                <div className="flex items-center justify-between gap-3 pt-1">
                  <span className="text-xs text-[#57534E]">
                    Lưu trực tiếp vào PostgreSQL ·{' '}
                    {autoFlushFlume ? 'Tự động gửi ngay sang Apache Flume' : 'Lưu tạm chờ nhấn đồng bộ sang Flume'}
                  </span>
                  <button
                    type="submit"
                    disabled={submitting}
                    className="btn-step inline-flex items-center gap-1.5 px-4 py-2 text-xs font-semibold rounded bg-[#C2410C] text-white hover:bg-[#9A3412] cursor-pointer disabled:opacity-50"
                  >
                    <Send className="w-3.5 h-3.5" />
                    {submitting ? 'Đang xử lý...' : 'Gửi tương tác & cập nhật gợi ý'}
                  </button>
                </div>
              </form>

              {detail.similar_items?.length > 0 && (
                <section className="space-y-2.5">
                  <h3 className="text-sm font-bold text-[#18181B]">
                    Sản phẩm tương đồng gợi ý thêm
                  </h3>
                  <div className="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
                    {detail.similar_items.slice(0, 4).map((sim) => (
                      <button
                        key={sim.parent_asin}
                        type="button"
                        onClick={() => onSelectSimilar(sim.parent_asin)}
                        className="flex items-center gap-3 p-2.5 bg-white border border-[#E5DFD6] rounded-lg hover:border-[#C2410C] text-left cursor-pointer"
                      >
                        <div className="w-12 h-12 shrink-0 flex items-center justify-center bg-white border border-[#EFEAE2] rounded p-1">
                          {sim.image_url ? (
                            <img src={sim.image_url} alt={sim.title} className="max-h-10 max-w-10 object-contain" />
                          ) : (
                            <Package className="w-5 h-5 text-[#A89E8E]" />
                          )}
                        </div>
                        <div className="min-w-0 flex-1">
                          <p className="text-xs font-semibold text-[#18181B] line-clamp-2">{sim.title}</p>
                          <p className="font-mono-data text-[11px] text-[#57534E]">{sim.parent_asin}</p>
                        </div>
                      </button>
                    ))}
                  </div>
                </section>
              )}

              <section className="space-y-2.5">
                <h3 className="text-sm font-bold text-[#18181B]">
                  Đánh giá của khách hàng trong kho dữ liệu ({detail.reviews?.length || 0})
                </h3>
                {detail.reviews?.length ? (
                  <div className="space-y-2.5">
                    {detail.reviews.map((rev) => (
                      <div key={rev.event_id} className="bg-white border border-[#E5DFD6] rounded-lg p-3.5 space-y-1.5">
                        <div className="flex items-center justify-between gap-2 text-xs">
                          <div className="flex items-center gap-2">
                            <span className="font-mono-data font-medium text-[#18181B]">{rev.user_id}</span>
                            {rev.data_split === 'web_live' && (
                              <span className="px-1.5 py-0.5 text-[10px] font-semibold rounded bg-[#FFF7ED] text-[#9A3412] border border-[#FED7AA]">
                                Tương tác mới trên Web
                              </span>
                            )}
                          </div>
                          <div className="flex items-center gap-2 text-[#57534E]">
                            {rev.rating != null && (
                              <span className="font-mono-data font-semibold text-[#18181B] inline-flex items-center gap-0.5">
                                {Number(rev.rating).toFixed(0)}
                                <Star className="w-3 h-3 fill-[#D97706] text-[#D97706]" />
                              </span>
                            )}
                            <span className="font-mono-data text-[11px]">
                              {new Date(rev.event_time).toLocaleDateString('vi-VN')}
                            </span>
                          </div>
                        </div>
                        {rev.review_title && (
                          <p className="text-xs font-semibold text-[#18181B]">{rev.review_title}</p>
                        )}
                        {rev.review_text && (
                          <p className="text-xs text-[#57534E] leading-relaxed">{rev.review_text}</p>
                        )}
                      </div>
                    ))}
                  </div>
                ) : (
                  <p className="text-xs text-[#57534E] bg-white border border-[#E5DFD6] rounded-lg p-4">
                    Sản phẩm này chưa có bài bình luận mẫu nào trong tập trích xuất.
                  </p>
                )}
              </section>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
