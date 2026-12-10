# Milestone 11 — Stock Simulator Frontend

## Task 1 — Frontend Architecture & Application Setup
- Establish the React + TypeScript frontend using the project's existing tooling and conventions.
- Configure routing, application layout, environment variables, API client, and development scripts.
- Implement a modular structure separating pages, reusable components, API services, application state, and domain-specific UI.
- Integrate the FastAPI backend using typed API contracts.
- Implement centralized API error handling, loading states, and authentication state management.
- Configure protected routes and persistent authentication across page refreshes.
- Establish a consistent design system with reusable components, typography, spacing, and responsive layouts.

## Task 2 — Authentication & Portfolio Interface
- Implement registration, login, and logout screens.
- Integrate authentication endpoints and securely manage access tokens.
- Build the main application dashboard displaying user portfolios and available trading sessions.
- Implement portfolio creation and configuration, including starting capital and supported simulation settings.
- Display portfolio balance, available cash, equity, holdings, and performance summaries.
- Implement portfolio history and session history views.
- Handle empty states, validation errors, loading states, and expired authentication.

## Task 3 — Trading Session & Market Interface
- Implement trading session creation and configuration.
- Build the main trading interface with available instruments, historical price charts, and current simulation date.
- Display OHLCV market information for the selected instrument.
- Integrate simulation controls: start, pause, resume, advance, and finish.
- Display session progress, trading period, and current portfolio state.
- Ensure all displayed market information respects the simulation clock and never exposes future historical data.
- Support instrument search, selection, and navigation.
- Handle unavailable market data, incomplete datasets, and session errors.

## Task 4 — Trading & Portfolio Management Interface
- Implement order entry forms for market and limit orders.
- Display order details, validation results, and execution status.
- Build order history with filtering and order lifecycle information.
- Display executions, quantities, prices, timestamps, fees, and slippage.
- Implement portfolio holdings and position details.
- Display cash balance, realized and unrealized P&L, total equity, and performance history.
- Add charts for portfolio equity and returns over the simulation period.
- Display relevant performance metrics, including total return and maximum drawdown.
- Ensure frontend calculations do not replace authoritative financial calculations from the backend.

## Task 5 — Integration, UX & Testing
- Integrate all frontend workflows with the FastAPI backend.
- Validate API contracts and handle authentication failures, network errors, and backend unavailability.
- Implement responsive layouts for desktop and smaller screens.
- Add appropriate feedback for user actions, including order submission, cancellation, simulation controls, and session completion.
- Add component tests, page tests, and end-to-end tests for the main user journeys.
- Test complete workflows: registration, portfolio creation, session creation, trading, portfolio inspection, and session completion.
- Verify that frontend state remains consistent after page refreshes and session recovery.
- Document frontend setup, environment variables, application structure, and API integration.
