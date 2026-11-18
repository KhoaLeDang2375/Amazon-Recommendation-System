import React, { useEffect, useState } from 'react';
import { Store, Activity, BarChart3, Database } from 'lucide-react';
import { api, formatNumber } from './api';
import StorefrontView from './components/StorefrontView';
import FlumePipelineView from './components/FlumePipelineView';
import BenchmarkView from './components/BenchmarkView';
import CustomSelect from './components/CustomSelect';

const NAV_TABS = [
  { key: 'storefront', label: 'Trải nghiệm gợi ý', icon: Store },
  { key: 'flume', label: 'Pipeline Flume → HDFS', icon: Activity },
  { key: 'benchmark', label: 'Thực nghiệm & Kho dữ liệu', icon: BarChart3 },
];

export default function App() {
  const [activeTab, setActiveTab] = useState('storefront');
  const [categories, setCategories] = useState([
    { key: 'All_Beauty', label: 'Mỹ phẩm & Làm đẹp (All Beauty)' },
    { key: 'Video_Games', label: 'Trò chơi điện tử (Video Games)' },
    { key: 'Industrial_and_Scientific', label: 'Công nghiệp & Khoa học (Industrial)' },
  ]);
  const [selectedCategory, setSelectedCategory] = useState('All_Beauty');
  const [autoFlushFlume, setAutoFlushFlume] = useState(false);
  const [health, setHealth] = useState(null);
  const [refreshSignal, setRefreshSignal] = useState(0);

  const refreshSystem = () => {
    setRefreshSignal((n) => n + 1);
    api.health().then(setHealth).catch(() => {});
    api
      .categories()
      .then((cats) => {
        if (Array.isArray(cats) && cats.length > 0) setCategories(cats);
      })
      .catch(() => {});
  };

  useEffect(() => {
    refreshSystem();
  }, []);

  return (
    <div className="min-h-screen flex flex-col bg-[#FAF8F5] text-[#18181B]">
      <header className="sticky top-0 z-30 bg-white/95 backdrop-blur-sm border-b border-[#E5DFD6]">
        <div className="max-w-7xl mx-auto px-4 sm:px-6">
          {/* Tier 1: Brand & System Status */}
          <div className="py-2.5 flex flex-wrap items-center justify-between gap-2 border-b border-[#EFEAE2]">
            <div className="flex items-baseline gap-2.5 min-w-0">
              <h1 className="text-base sm:text-lg font-bold tracking-tight text-[#18181B] truncate">
                Hệ thống Gợi ý Sản phẩm · Amazon Reviews 2023
              </h1>
            </div>

            <div className="flex items-center gap-2 shrink-0">
              {health?.db_ok && (
                <span
                  className="whitespace-nowrap inline-flex items-center gap-1.5 px-3 py-1 rounded-full bg-[#ECFDF5] border border-[#A7F3D0] text-[11px] font-medium text-[#047857] font-mono-data"
                  title="Kho dữ liệu PostgreSQL đang hoạt động"
                >
                  <Database className="w-3 h-3 shrink-0" />
                  {formatNumber(health.warehouse_counts?.items)} sản phẩm
                </span>
              )}
            </div>
          </div>

          {/* Tier 2: Primary Navigation & Category Context */}
          <div className="py-2 flex flex-col md:flex-row md:items-center justify-between gap-2.5">
            <nav
              className="flex items-center gap-1.5 overflow-x-auto no-scrollbar"
              aria-label="Điều hướng chính"
            >
              {NAV_TABS.map((tab) => {
                const Icon = tab.icon;
                const active = activeTab === tab.key;
                return (
                  <button
                    key={tab.key}
                    type="button"
                    onClick={() => setActiveTab(tab.key)}
                    className={`btn-step whitespace-nowrap inline-flex items-center gap-1.5 px-3.5 h-9 text-xs font-semibold rounded-lg cursor-pointer shrink-0 ${
                      active
                        ? 'bg-[#18181B] text-white shadow-xs'
                        : 'bg-transparent text-[#57534E] hover:text-[#18181B] hover:bg-[#F3EFEA]'
                    }`}
                  >
                    <Icon className="w-3.5 h-3.5 shrink-0" />
                    {tab.label}
                  </button>
                );
              })}
            </nav>

            <div className="flex items-center gap-2 shrink-0">
              <label
                htmlFor="category-select"
                className="text-xs font-medium text-[#57534E] whitespace-nowrap"
              >
                Ngành hàng:
              </label>
              <CustomSelect
                id="category-select"
                value={selectedCategory}
                onChange={setSelectedCategory}
                ariaLabel="Chọn ngành hàng"
                align="right"
                className="w-64 sm:w-72"
                options={categories.map((cat) => ({
                  value: cat.key,
                  label: cat.label,
                }))}
              />
            </div>
          </div>
        </div>
      </header>

      <main className="flex-1 max-w-7xl w-full mx-auto px-4 sm:px-6 py-6">
        <div className={activeTab === 'storefront' ? 'block tab-panel-enter' : 'hidden'}>
          <StorefrontView
            category={selectedCategory}
            autoFlushFlume={autoFlushFlume}
            onToggleAutoFlush={setAutoFlushFlume}
            onEventsChanged={refreshSystem}
          />
        </div>
        <div className={activeTab === 'flume' ? 'block tab-panel-enter' : 'hidden'}>
          <FlumePipelineView
            refreshSignal={refreshSignal}
            isActive={activeTab === 'flume'}
          />
        </div>
        <div className={activeTab === 'benchmark' ? 'block tab-panel-enter' : 'hidden'}>
          <BenchmarkView category={selectedCategory} warehouseHealth={health} />
        </div>
      </main>
    </div>
  );
}
