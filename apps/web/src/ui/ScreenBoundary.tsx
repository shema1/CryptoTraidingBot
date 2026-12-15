// A screen that fails to render must not blank the whole UI: the header, navigation and Emergency Stop stay alive
// and the screen says what happened instead (b3-ui.md, M5). The usual cause is a backend running another version of
// the code than the UI, e.g. after an update without a restart or without `alembic upgrade head`.
import { Component, type ErrorInfo, type ReactNode } from "react";

type Props = { children: ReactNode };
type State = { failed: string | null };

export class ScreenBoundary extends Component<Props, State> {
  state: State = { failed: null };

  static getDerivedStateFromError(error: unknown): State {
    return { failed: error instanceof Error ? error.message : String(error) };
  }

  componentDidCatch(error: unknown, info: ErrorInfo): void {
    // Only the render error and the component stack: no session data passes through here.
    console.error("screen_render_failed", error, info.componentStack);
  }

  render(): ReactNode {
    if (this.state.failed === null) return this.props.children;
    return (
      <div className="banner banner--error" role="alert">
        <strong>Цей екран не вдалося показати.</strong>
        <div>
          Найчастіше причина — бекенд працює на іншій версії коду, ніж інтерфейс: після оновлення процеси не
          перезапущені або не застосовані міграції БД. Версії процесів видно в «Дані → Задачі».
        </div>
        <div className="banner__hint">
          Решта інтерфейсу працює: інші екрани, Emergency Stop і закриття позиції доступні. Технічна причина:{" "}
          <code>{this.state.failed}</code>
        </div>
        <div>
          <button type="button" onClick={() => this.setState({ failed: null })}>
            Спробувати ще раз
          </button>
        </div>
      </div>
    );
  }
}
