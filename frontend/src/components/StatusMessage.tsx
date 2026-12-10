export function ErrorMessage({ message }: { message: string }) {
  return (
    <div className="notice notice-error" role="alert">
      {message}
    </div>
  );
}

export function LoadingMessage({ label = "Loading…" }: { label?: string }) {
  return (
    <p className="screen-message" role="status">
      {label}
    </p>
  );
}

export function EmptyState({
  title,
  description,
  action,
}: {
  title: string;
  description: string;
  action?: ReactNode;
}) {
  return (
    <section className="empty-state">
      <div className="empty-icon" aria-hidden="true">—</div>
      <h3>{title}</h3>
      <p>{description}</p>
      {action}
    </section>
  );
}
import type { ReactNode } from "react";

