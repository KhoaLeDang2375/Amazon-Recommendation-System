import React from 'react';
import { Package, Star, ThumbsUp, ShoppingBag, Eye, CheckCircle2 } from 'lucide-react';
import { formatNumber, formatPrice } from '../api';

export default function ProductCard({
  item,
  rank,
  onOpenDetail,
  onQuickInteract,
  busyAsin,
  showReason = false,
}) {
  const priceText = formatPrice(item.price, item.price_status);
  const isBusy = busyAsin === item.parent_asin;

  return (
    <article className="interactive-card flex flex-col bg-white border border-[#E5DFD6] rounded-lg overflow-hidden">
      <button
        type="button"
        onClick={() => onOpenDetail(item.parent_asin)}
        className="relative h-44 w-full bg-white border-b border-[#EFEAE2] flex items-center justify-center p-4 cursor-pointer overflow-hidden text-left"
        aria-label={`Xem chi tiết ${item.title}`}
      >
        {item.image_url ? (
          <img
            src={item.image_url}
            alt={item.title}
            loading="lazy"
            className="product-thumb max-h-36 max-w-full object-contain"
          />
        ) : (
          <div className="flex flex-col items-center justify-center text-[#A89E8E] gap-1.5">
            <Package className="w-8 h-8 stroke-[1.5]" />
            <span className="text-xs">Chưa có ảnh</span>
          </div>
        )}

        {rank ? (
          <span className="font-mono-data absolute top-2.5 left-2.5 px-2 py-0.5 text-xs font-semibold rounded bg-[#18181B] text-[#FAF8F5]">
            #{rank}
          </span>
        ) : item.popularity_rank ? (
          <span className="font-mono-data absolute top-2.5 left-2.5 px-2 py-0.5 text-[11px] font-medium rounded bg-[#F3EFEA] text-[#57534E] border border-[#E5DFD6]">
            Phổ biến #{formatNumber(item.popularity_rank)}
          </span>
        ) : null}

        <div className="absolute top-2.5 right-2.5 flex flex-col items-end gap-1">
          {item.is_hit && (
            <span className="inline-flex items-center gap-1 px-2 py-0.5 text-xs font-semibold rounded bg-[#ECFDF5] text-[#047857] border border-[#A7F3D0]">
              <CheckCircle2 className="w-3.5 h-3.5" />
              Đoán trúng 2022
            </span>
          )}
          {showReason && item.is_fallback && (
            <span className="px-2 py-0.5 text-[11px] font-medium rounded bg-[#FFFBEB] text-[#B45309] border border-[#FDE68A]">
              Phổ biến toàn ngành
            </span>
          )}
        </div>
      </button>

      <div className="flex-1 p-4 flex flex-col gap-2">
        <div className="flex items-center justify-between gap-2 text-xs text-[#57534E]">
          <span className="truncate font-medium">
            {item.store || item.main_category || 'Danh mục Amazon'}
          </span>
          <span className="font-mono-data shrink-0 text-[11px] text-[#78716C]">
            {item.parent_asin}
          </span>
        </div>

        <h3
          onClick={() => onOpenDetail(item.parent_asin)}
          className="text-sm font-semibold text-[#18181B] leading-snug line-clamp-2 cursor-pointer hover:text-[#C2410C]"
          title={item.title}
        >
          {item.title}
        </h3>

        <div className="flex items-center justify-between gap-2 text-xs pt-0.5">
          <div className="flex items-center gap-1 text-[#18181B]">
            <Star className="w-3.5 h-3.5 fill-[#D97706] text-[#D97706]" />
            <span className="font-mono-data font-semibold">
              {item.average_rating != null ? Number(item.average_rating).toFixed(1) : '—'}
            </span>
            <span className="text-[#57534E] tabular-nums">
              ({formatNumber(item.rating_number || 0)} lượt)
            </span>
          </div>
          {priceText ? (
            <span className="font-mono-data text-sm font-semibold text-[#18181B]" title="Giá tham khảo từ bộ dữ liệu 2023">
              {priceText}
            </span>
          ) : (
            <span className="text-[11px] text-[#78716C]">Chưa ghi giá</span>
          )}
        </div>

        {showReason && item.reason && (
          <p className="text-xs text-[#57534E] border-t border-[#EFEAE2] pt-2 leading-snug line-clamp-2 min-h-[2.25rem]">
            {item.reason}
          </p>
        )}

        <div className="mt-auto pt-2.5 grid grid-cols-3 gap-1.5 border-t border-[#F3EFEA]">
          <button
            type="button"
            disabled={isBusy}
            onClick={() => onOpenDetail(item.parent_asin)}
            className="btn-step h-8 px-2 text-[11px] font-medium leading-none whitespace-nowrap inline-flex items-center justify-center gap-1 rounded border border-[#D6CEC2] bg-white text-[#18181B] hover:bg-[#F3EFEA] cursor-pointer disabled:opacity-50"
          >
            <Eye className="w-3.5 h-3.5 shrink-0" />
            Chi tiết
          </button>
          <button
            type="button"
            disabled={isBusy}
            onClick={() => onQuickInteract(item.parent_asin, 'rate', 5)}
            className="btn-step h-8 px-2 text-[11px] font-medium leading-none whitespace-nowrap inline-flex items-center justify-center gap-1 rounded border border-[#E5DFD6] bg-[#FFF7ED] text-[#9A3412] hover:bg-[#FFEDD5] cursor-pointer disabled:opacity-50"
            title="Chấm 5 sao để thêm vào sở thích cá nhân"
          >
            <ThumbsUp className="w-3.5 h-3.5 shrink-0" />
            Thích 5★
          </button>
          <button
            type="button"
            disabled={isBusy}
            onClick={() => onQuickInteract(item.parent_asin, 'buy_sim', 5)}
            className="btn-step h-8 px-2 text-[11px] font-semibold leading-none whitespace-nowrap inline-flex items-center justify-center gap-1 rounded bg-[#C2410C] text-white hover:bg-[#9A3412] cursor-pointer disabled:opacity-50"
            title="Giả lập thao tác mua hàng để cập nhật gợi ý tức thì"
          >
            <ShoppingBag className="w-3.5 h-3.5 shrink-0" />
            Mua thử
          </button>
        </div>
      </div>
    </article>
  );
}
