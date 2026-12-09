import { forwardRef, type SVGProps } from "react";

// Ekai mark (same art as the favicon; the Otto mascot art was replaced), inlined so CSS/JS can animate parts:
// - Pass className="otto-working" for the bob + blink (see index.css). Each eye
//   (Otto's two and the buddy starfish's two) is a `g.otto-eye` group of
//   sclera + pupil + glint so the blink collapses each eye in place.
// - Otto's two pupils (black disc + glint) are additionally wrapped in
//   `g.otto-pupil` groups that OttoEyes slides toward the cursor; the ref is
//   forwarded to the root svg so OttoEyes can query them. The buddy's eyes
//   have no pupil group and stay still.
export const OttoIcon = forwardRef<SVGSVGElement, SVGProps<SVGSVGElement>>(
  function OttoIcon(props, ref) {
    return (
      <svg ref={ref} viewBox="0 0 1024 1024" fill="none" aria-hidden="true" {...props}>
        <rect width="1024" height="1024" rx="238" fill="#171717" />
        <path
          d="M311 549H677A183 183 0 1 0 622 677"
          fill="none"
          stroke="#FAFAFA"
          strokeWidth="46"
          strokeLinecap="round"
        />
        <circle className="ekai-mark-dot" cx="731" cy="293" r="64" fill="#E63946" />
      </svg>
    );
  },
);
