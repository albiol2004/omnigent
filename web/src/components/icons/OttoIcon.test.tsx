import { cleanup, render } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import { OttoIcon } from "./OttoIcon";

afterEach(cleanup);

describe("OttoIcon", () => {
  it("renders the Ekai mark with a dot the working indicator can animate", () => {
    const { container } = render(<OttoIcon className="otto-working" />);
    // ekai-overrides.css pulses `.otto-working .ekai-mark-dot`; CSS selectors fail
    // silently, so dropping the class would freeze the working indicator.
    expect(container.querySelectorAll("svg .ekai-mark-dot")).toHaveLength(1);
  });

  it("spreads props onto the root svg and stays hidden from screen readers", () => {
    const { container } = render(<OttoIcon className="otto-working h-4" />);
    const svg = container.querySelector("svg");
    // The animation is opt-in via className, so the spread must reach the root.
    expect(svg).toHaveClass("otto-working");
    // The art's coordinate space; consumers size via className so a viewBox
    // change silently distorts the mascot everywhere.
    expect(svg).toHaveAttribute("viewBox", "0 0 1024 1024");
    // Decorative by default; the pin's aria-live region must only
    // ever announce the "Working…" text.
    expect(svg).toHaveAttribute("aria-hidden", "true");
  });

  it("lets callers override aria-hidden for the new-chat hero render", () => {
    const { container } = render(<OttoIcon role="img" aria-label="Omnigent" aria-hidden={false} />);
    const svg = container.querySelector("svg");
    // NewChatDialog renders the mascot as a meaningful image; the override
    // only works while the spread stays after the aria-hidden default.
    expect(svg).toHaveAttribute("aria-hidden", "false");
    expect(svg).toHaveAttribute("aria-label", "Omnigent");
  });
});
