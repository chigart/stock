import type {
  Portfolio,
  QuickStartOptions,
  SimulationListItem,
} from "../api/types";

export interface DashboardData {
  portfolios: Portfolio[];
  sessions: SimulationListItem[];
  options: QuickStartOptions | null;
}

const MAX_CACHED_USERS = 4;
const cache = new Map<string, DashboardData>();

export function getDashboardData(userId: string): DashboardData | null {
  const data = cache.get(userId);
  if (!data) return null;
  cache.delete(userId);
  cache.set(userId, data);
  return data;
}

export function setDashboardData(userId: string, data: DashboardData): void {
  cache.delete(userId);
  cache.set(userId, data);
  if (cache.size > MAX_CACHED_USERS) {
    const oldestUserId = cache.keys().next().value;
    if (oldestUserId !== undefined) cache.delete(oldestUserId);
  }
}

export function clearDashboardData(): void {
  cache.clear();
}
