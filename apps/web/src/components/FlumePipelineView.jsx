import React, { useEffect, useState } from 'react';
import {
  Database,
  FileText,
  HardDrive,
  RefreshCw,
  UploadCloud,
  CheckCircle2,
  Clock,
  AlertCircle,
  ArrowRight,
  Star,
} from 'lucide-react';
import { api, formatNumber } from '../api';

export default function FlumePipelineView({ refreshSignal, isActive = true }) {
  const [status, setStatus] = useState(null);
  const [loading, setLoading] = useState(false);
  const [flushing, setFlushing] = useState(false);
  const [flushMsg, setFlushMsg] = useState('');
  const [error, setError] = useState('');

  const loadStatus = async () => {
    setLoading(true);
    setError('');
    try {
      const data = await api.flumeStatus();
      setStatus(data);
    } catch (err) {
      setError(err.message);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    if (isActive) {
      loadStatus();
    }
  }, [isActive, refreshSignal]);

  const handleFlush = async () => {
    setFlushing(true);
    setError('');
    setFlushMsg('');
    try {
      const res = await api.flumeFlush();
      setStatus(res.pipeline_status);
      setFlushMsg(res.flush_result?.message || 'Đã gửi các sự kiện sang thư mục chờ của Flume.');
      setTimeout(() => {
        loadStatus();
      }, 1500);
    } catch (err) {
      setError(err.message);
    } finally {
      setFlushing(false);
    }
  };

  const counts = status?.counts || {};
  const spoolFiles = status?.spool_files || [];
  const hdfs = status?.hdfs || {};
  const recentEvents = status?.recent_events || [];

  return (
    <div className="space-y-6">
      <section className="bg-white border border-[#E5DFD6] rounded-lg p-5 flex flex-col md:flex-row md:items-center justify-between gap-4">
        <div className="space-y-1">
          <h2 className="text-lg font-bold text-[#18181B]">
            Luồng thu thập sự kiện trực tiếp: PostgreSQL → Apache Flume → HDFS
          </h2>
          <p className="text-xs text-[#57534E]">
            Mỗi thao tác của khách hàng trên Web được lưu ngay vào bảng <code className="font-mono-data">reviews</code> (<code className="font-mono-data">data_split=&apos;web_live&apos;</code>), sau đó ghi ra thư mục chờ <code className="font-mono-data">{status?.spool_dir || 'data/spool'}</code> để Apache Flume đưa xuống <code className="font-mono-data">/project/raw/web_events/v1</code>.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2.5 shrink-0">
          <button
            type="button"
            onClick={loadStatus}
            disabled={loading}
            className="btn-step inline-flex items-center gap-1.5 px-3 py-2 text-xs font-medium rounded-md border border-[#D6CEC2] bg-white text-[#18181B] hover:bg-[#F3EFEA] cursor-pointer disabled:opacity-50"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin' : ''}`} />
            Cập nhật trạng thái
          </button>
          <button
            type="button"
            onClick={handleFlush}
            disabled={flushing || Number(counts.buffered_events || 0) === 0}
            className="btn-step inline-flex items-center gap-1.5 px-4 py-2 text-xs font-semibold rounded-md bg-[#C2410C] text-white hover:bg-[#9A3412] cursor-pointer disabled:opacity-45"
          >
            <UploadCloud className="w-4 h-4" />
            {flushing
              ? 'Đang gửi sang Flume...'
              : `Đồng bộ ${formatNumber(counts.buffered_events || 0)} sự kiện sang Flume`}
          </button>
        </div>
      </section>

      {flushMsg && (
        <div className="flex items-center gap-2 px-4 py-3 rounded-lg bg-[#ECFDF5] border border-[#A7F3D0] text-xs font-medium text-[#065F46]">
          <CheckCircle2 className="w-4 h-4 text-[#047857] shrink-0" />
          <span>{flushMsg}</span>
        </div>
      )}

      {error && (
        <div className="flex items-center gap-2 px-4 py-3 rounded-lg bg-[#FEF2F2] border border-[#FECACA] text-xs text-[#B91C1C]">
          <AlertCircle className="w-4 h-4 shrink-0" />
          <span>{error}</span>
        </div>
      )}

      {/* 3-Stage Pipeline Inspection */}
      <section className="grid grid-cols-1 lg:grid-cols-3 gap-5">
        {/* Stage 1: PostgreSQL Buffer */}
        <div className="bg-white border border-[#E5DFD6] rounded-lg p-5 space-y-4">
          <div className="flex items-center justify-between">
            <div className="flex items-center gap-2">
              <Database className="w-4 h-4 text-[#C2410C]" />
              <h3 className="text-sm font-bold text-[#18181B]">Chặng 1 · Lưu tạm tại PostgreSQL</h3>
            </div>
            <ArrowRight className="w-4 h-4 text-[#A89E8E] hidden lg:block" />
          </div>

          <div className="grid grid-cols-3 divide-x divide-[#EFEAE2] border-y border-[#EFEAE2] py-2">
            <div className="pr-2">
              <p className="text-[11px] text-[#57534E]">Chờ đồng bộ</p>
              <p className="font-mono-data text-lg font-bold text-[#B45309]">
                {formatNumber(counts.buffered_events || 0)}
              </p>
            </div>
            <div className="px-3">
              <p className="text-[11px] text-[#57534E]">Đã qua Flume</p>
              <p className="font-mono-data text-lg font-bold text-[#047857]">
                {formatNumber(counts.synced_events || 0)}
              </p>
            </div>
            <div className="pl-3">
              <p className="text-[11px] text-[#57534E]">Tổng sự kiện mới</p>
              <p className="font-mono-data text-lg font-bold text-[#18181B]">
                {formatNumber(counts.total_web_events || 0)}
              </p>
            </div>
          </div>

          <p className="text-xs text-[#57534E]">
            Mỗi thao tác đều gắn mã định danh duy nhất (<code className="font-mono-data">event_id</code>) để bảo đảm không ghi trùng khi đồng bộ lại.
          </p>
        </div>

        {/* Stage 2: Flume SpoolDir */}
        <div className="bg-white border border-[#E5DFD6] rounded-lg p-5 space-y-3">
          <div className="flex items-center justify-between pb-2 border-b border-[#EFEAE2]">
            <div className="flex items-center gap-2">
              <FileText className="w-4 h-4 text-[#C2410C]" />
              <h3 className="text-sm font-bold text-[#18181B]">Chặng 2 · Thư mục chờ Apache Flume</h3>
            </div>
            <ArrowRight className="w-4 h-4 text-[#A89E8E] hidden lg:block" />
          </div>

          <div className="max-h-44 overflow-y-auto divide-y divide-[#EFEAE2] pr-1">
            {spoolFiles.length > 0 ? (
              spoolFiles.map((f) => (
                <div
                  key={f.name}
                  className="flex items-center justify-between gap-2 py-2 text-xs"
                >
                  <div className="min-w-0 flex-1">
                    <p className="font-mono-data text-[11px] font-medium text-[#18181B] truncate" title={f.name}>
                      {f.name}
                    </p>
                    <p className="font-mono-data text-[10px] text-[#57534E]">
                      {formatNumber(f.bytes)} bytes
                    </p>
                  </div>
                  <span
                    className={`shrink-0 px-2 py-0.5 text-[10px] font-semibold rounded ${
                      f.status === 'COMPLETED'
                        ? 'bg-[#ECFDF5] text-[#047857]'
                        : 'bg-[#FFFBEB] text-[#B45309]'
                    }`}
                  >
                    {f.status === 'COMPLETED' ? 'Đã nạp xong' : 'Đang chờ Flume'}
                  </span>
                </div>
              ))
            ) : (
              <p className="text-xs text-[#57534E] py-5 text-center">
                Chưa có tệp sự kiện nào trong thư mục chờ <code className="font-mono-data">data/spool</code>.
              </p>
            )}
          </div>
        </div>

        {/* Stage 3: HDFS Sink */}
        <div className="bg-white border border-[#E5DFD6] rounded-lg p-5 space-y-3">
          <div className="flex items-center justify-between pb-2 border-b border-[#EFEAE2]">
            <div className="flex items-center gap-2">
              <HardDrive className="w-4 h-4 text-[#047857]" />
              <h3 className="text-sm font-bold text-[#18181B]">Chặng 3 · Lưu trữ trên HDFS</h3>
            </div>
            <span
              className={`whitespace-nowrap px-2 py-0.5 text-[10px] font-semibold rounded ${
                !status
                  ? 'bg-[#FAF8F5] text-[#57534E] border border-[#E5DFD6]'
                  : hdfs.reachable
                    ? 'bg-[#ECFDF5] text-[#047857]'
                    : 'bg-[#FEF2F2] text-[#B91C1C]'
              }`}
            >
              {!status
                ? 'Đang kiểm tra HDFS...'
                : hdfs.reachable
                  ? 'HDFS đang hoạt động'
                  : 'HDFS chưa kết nối'}
            </span>
          </div>

          <div className="max-h-44 overflow-y-auto divide-y divide-[#EFEAE2] pr-1">
            {hdfs.batches?.length > 0 ? (
              hdfs.batches.map((b) => (
                <div
                  key={b.batch_dir}
                  className="py-2 text-xs space-y-1"
                >
                  <p className="font-mono-data text-[11px] font-semibold text-[#18181B] truncate">
                    {b.hdfs_path}
                  </p>
                  {b.files?.length > 0 ? (
                    b.files.map((hf) => (
                      <div key={hf.name} className="flex items-center justify-between text-[11px] text-[#57534E]">
                        <span className="font-mono-data truncate">{hf.name}</span>
                        <span className="font-mono-data shrink-0">
                          {formatNumber(hf.bytes)} B ·{' '}
                          <strong className={hf.state === 'FINALIZED' ? 'text-[#047857]' : 'text-[#B45309]'}>
                            {hf.state === 'FINALIZED' ? 'Đã hoàn tất' : 'Đang ghi (.tmp)'}
                          </strong>
                        </span>
                      </div>
                    ))
                  ) : (
                    <p className="text-[11px] text-[#57534E]">Đang chờ Flume đóng tệp trên HDFS (sau 15 giây)...</p>
                  )}
                </div>
              ))
            ) : (
              <p className="text-xs text-[#57534E] py-5 text-center">
                {!status
                  ? 'Đang tải danh sách lô dữ liệu trên HDFS...'
                  : hdfs.reachable
                    ? 'Chưa có lô dữ liệu nào trong /project/raw/web_events/v1.'
                    : 'Chưa kết nối được với WebHDFS tại cổng 9870.'}
              </p>
            )}
          </div>
        </div>
      </section>

      {/* Live Events Table */}
      <section className="bg-white border border-[#E5DFD6] rounded-lg overflow-hidden">
        <div className="px-5 py-3.5 border-b border-[#EFEAE2] flex items-center justify-between">
          <h3 className="text-sm font-bold text-[#18181B]">
            Nhật ký tương tác mới trên Web ({recentEvents.length})
          </h3>
          <span className="text-xs text-[#57534E]">Tách biệt thời điểm phát sinh và thời điểm ghi nhận</span>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse text-xs">
            <thead>
              <tr className="bg-[#FAF8F5] border-b border-[#E5DFD6] text-[#57534E]">
                <th className="py-2.5 px-4 font-semibold">Mã sự kiện</th>
                <th className="py-2.5 px-4 font-semibold">Tài khoản</th>
                <th className="py-2.5 px-4 font-semibold">Ngành &amp; sản phẩm</th>
                <th className="py-2.5 px-4 font-semibold">Hành động &amp; đánh giá</th>
                <th className="py-2.5 px-4 font-semibold">Thời gian phát sinh</th>
                <th className="py-2.5 px-4 font-semibold">Trạng thái đồng bộ</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-[#EFEAE2]">
              {recentEvents.length > 0 ? (
                recentEvents.map((ev) => (
                  <tr key={ev.event_id} className="hover:bg-[#FAF8F5]">
                    <td className="py-2.5 px-4 font-mono-data text-[11px] text-[#57534E]">
                      {ev.event_id.slice(0, 14)}
                    </td>
                    <td className="py-2.5 px-4 font-mono-data text-[11px] font-medium text-[#18181B]">
                      {ev.user_id}
                    </td>
                    <td className="py-2.5 px-4 max-w-xs">
                      <p className="font-medium text-[#18181B] truncate">{ev.item_title || ev.parent_asin}</p>
                      <p className="font-mono-data text-[11px] text-[#57534E]">
                        {ev.category} · {ev.parent_asin}
                      </p>
                    </td>
                    <td className="py-2.5 px-4">
                      <div className="flex items-center gap-1.5">
                        <span className="px-2 py-0.5 rounded bg-[#F3EFEA] text-[#18181B] font-mono-data text-[11px]">
                          {ev.event_type}
                        </span>
                        {ev.rating != null && (
                          <span className="font-mono-data font-semibold inline-flex items-center gap-0.5">
                            {Number(ev.rating).toFixed(0)}
                            <Star className="w-3 h-3 fill-[#D97706] text-[#D97706]" />
                          </span>
                        )}
                      </div>
                    </td>
                    <td className="py-2.5 px-4 font-mono-data text-[11px] text-[#57534E]">
                      {new Date(ev.event_time).toLocaleString('vi-VN')}
                    </td>
                    <td className="py-2.5 px-4">
                      {ev.flume_synced ? (
                        <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded bg-[#ECFDF5] text-[#047857] border border-[#A7F3D0] text-[11px] font-medium">
                          <CheckCircle2 className="w-3 h-3" />
                          {ev.flume_batch_id || 'Đã đồng bộ'}
                        </span>
                      ) : (
                        <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded bg-[#FFFBEB] text-[#B45309] border border-[#FDE68A] text-[11px] font-medium">
                          <Clock className="w-3 h-3" />
                          Đang lưu tạm chờ đồng bộ
                        </span>
                      )}
                    </td>
                  </tr>
                ))
              ) : (
                <tr>
                  <td colSpan={6} className="py-10 text-center text-[#57534E]">
                    Chưa có sự kiện mới nào trên Web. Hãy thử thích hoặc mua một sản phẩm ở tab Trải nghiệm gợi ý.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
