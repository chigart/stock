export interface ApiErrorBody {
  error?: {
    code?: string;
    message?: string;
    details?: unknown;
  };
}

export interface Page<T> {
  items: T[];
  limit: number;
  offset: number;
  total: number;
}

export interface User {
  id: string;
  email: string;
  created_at: string;
}

export interface TokenResponse {
  access_token: string;
  token_type: "bearer";
  expires_at: string;
}

export interface Position {
  instrument_key: string;
  quantity: number;
  average_cost: string;
}

export interface Portfolio {
  id: string;
  name: string;
  starting_cash: string;
  cash: string | null;
  market_value: string | null;
  equity: string | null;
  realized_pnl: string | null;
  unrealized_pnl: string | null;
  holdings: Position[];
  instruments: Instrument[];
  simulation_available: boolean;
  created_at: string;
}

export interface Instrument {
  instrument_key: string;
  source_dataset: string;
  category: string;
  symbol: string;
}

export interface InstrumentCoverage {
  instrument: Instrument;
  first_date: string;
  last_date: string;
}

export interface DatasetInspection {
  dataset_path: string;
  rows: number;
  first_session: string;
  last_session: string;
  session_count: number;
  instruments: InstrumentCoverage[];
}

export interface DatasetInspectionResponse {
  inspection: DatasetInspection;
  dataset_version: string;
}

export interface DailyBar {
  trade_date: string;
  instrument_key: string;
  open: string;
  high: string;
  low: string;
  close: string;
  volume: string;
}

export interface SimulationConfig {
  start_date: string;
  end_date: string;
  instrument_keys: string[];
  starting_cash: string;
  transaction_fee: string;
  slippage_bps: string;
  maximum_order_quantity: number | null;
  benchmark_instrument_key: string | null;
}

export interface SimulationMetrics {
  starting_equity: string;
  ending_equity: string;
  total_return: string;
  maximum_drawdown: string;
  benchmark_return: string | null;
  excess_return: string | null;
  completed_sessions: number;
}

export interface Snapshot {
  trade_date: string;
  cash: string;
  market_value: string;
  equity: string;
  realized_pnl: string;
  unrealized_pnl: string;
  daily_return: string;
  missing_instruments: string[];
  positions: Position[];
}

export interface SimulationSession {
  id: string;
  portfolio_id: string;
  dataset_path: string;
  dataset_version: string;
  status: "created" | "running" | "paused" | "finished";
  current_date: string | null;
  config: SimulationConfig;
  instruments: Instrument[];
  metrics: SimulationMetrics;
  positions: Position[];
  current_market_data: Record<string, DailyBar>;
  daily_returns?: Record<string, string | null>;
  latest_snapshot: Snapshot | null;
  version: number;
  created_at: string;
  updated_at: string;
}

export interface SimulationListItem {
  id: string;
  portfolio_id: string;
  dataset_path: string;
  dataset_version: string;
  status: SimulationSession["status"];
  current_date: string | null;
  config: SimulationConfig | null;
  instruments: Instrument[];
  simulation_available: boolean;
  version: number;
  created_at: string;
  updated_at: string;
}

export interface QuickStartPreset {
  id: string;
  title: string;
  description: string;
  start_date: string;
  end_date: string;
  instrument_count: number;
}

export interface QuickStartOptions {
  dataset_version: string;
  default_preset_id: string;
  presets: QuickStartPreset[];
}

export interface Order {
  id: string;
  session_id: string;
  engine_order_id: string;
  instrument_key: string;
  side: "buy" | "sell";
  order_type: "market" | "limit";
  quantity: number;
  status: "pending" | "filled" | "cancelled" | "rejected";
  submitted_at: string | null;
  payload: Record<string, unknown>;
}

export interface Execution {
  id: string;
  session_id: string;
  engine_order_id: string;
  engine_execution_id: string;
  instrument_key: string;
  executed_at: string;
  side: "buy" | "sell";
  quantity: number;
  price: string;
  fee: string;
  slippage: string;
}

export interface PortfolioPerformance {
  simulation_id: string | null;
  metrics: SimulationMetrics | null;
  items: Snapshot[];
  limit: number;
  offset: number;
  total: number;
  simulation_available: boolean;
}

export interface SessionCreateRequest {
  portfolio_id: string;
  dataset_path?: string;
  start_date: string;
  end_date: string;
  instrument_keys: string[];
  transaction_fee: string;
  slippage_bps: string;
  maximum_order_quantity: number | null;
  benchmark_instrument_key: string | null;
}

export interface QuickStartRequest {
  preset_id: string;
  portfolio_id?: string;
}

export interface OrderCreateRequest {
  instrument_key: string;
  side: "buy" | "sell";
  order_type: "market" | "limit";
  quantity: number;
  limit_price?: string;
}
