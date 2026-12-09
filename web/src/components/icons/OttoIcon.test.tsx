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
});
