import localFont from "next/font/local";

import "./fonts-extended.css";

// The font files live in the repo on purpose. next/font/google downloads them
// during every build, and Next 14 crashes when Google answers with a URL that
// has no file extension, which failed builds at random.
//
// These are the Latin subsets. fonts-extended.css holds the other subsets, and
// tailwind.config.ts puts both in each font stack.

export const fontMono = localFont({
  src: [
    {
      path: "./fonts/ibm-plex-mono/100-normal-latin.woff2",
      weight: "100",
      style: "normal",
    },
    {
      path: "./fonts/ibm-plex-mono/200-normal-latin.woff2",
      weight: "200",
      style: "normal",
    },
    {
      path: "./fonts/ibm-plex-mono/300-normal-latin.woff2",
      weight: "300",
      style: "normal",
    },
    {
      path: "./fonts/ibm-plex-mono/400-normal-latin.woff2",
      weight: "400",
      style: "normal",
    },
    {
      path: "./fonts/ibm-plex-mono/500-normal-latin.woff2",
      weight: "500",
      style: "normal",
    },
    {
      path: "./fonts/ibm-plex-mono/600-normal-latin.woff2",
      weight: "600",
      style: "normal",
    },
    {
      path: "./fonts/ibm-plex-mono/700-normal-latin.woff2",
      weight: "700",
      style: "normal",
    },
    {
      path: "./fonts/ibm-plex-mono/100-italic-latin.woff2",
      weight: "100",
      style: "italic",
    },
    {
      path: "./fonts/ibm-plex-mono/200-italic-latin.woff2",
      weight: "200",
      style: "italic",
    },
    {
      path: "./fonts/ibm-plex-mono/300-italic-latin.woff2",
      weight: "300",
      style: "italic",
    },
    {
      path: "./fonts/ibm-plex-mono/400-italic-latin.woff2",
      weight: "400",
      style: "italic",
    },
    {
      path: "./fonts/ibm-plex-mono/500-italic-latin.woff2",
      weight: "500",
      style: "italic",
    },
    {
      path: "./fonts/ibm-plex-mono/600-italic-latin.woff2",
      weight: "600",
      style: "italic",
    },
    {
      path: "./fonts/ibm-plex-mono/700-italic-latin.woff2",
      weight: "700",
      style: "italic",
    },
  ],
  variable: "--font-mono",
  display: "swap",
  // 7 weights x 2 styles = 14 files. Preloaded, they all went out at High
  // priority on every page and competed with the LCP text and image on a
  // slow mobile link. Mono sets only labels and ids, never the LCP, so it
  // loads on use instead; display: swap keeps that text visible meanwhile.
  preload: false,
});

// Aleo and Roboto are variable fonts: one file serves every weight. Listing the
// weights, rather than a range, keeps in-between weights such as 600 on 700.
export const fontSerif = localFont({
  src: [
    { path: "./fonts/aleo/latin.woff2", weight: "400", style: "normal" },
    { path: "./fonts/aleo/latin.woff2", weight: "700", style: "normal" },
  ],
  variable: "--font-serif",
  display: "swap",
  adjustFontFallback: "Times New Roman",
});

export const fontSans = localFont({
  src: [
    { path: "./fonts/roboto/latin.woff2", weight: "400", style: "normal" },
    { path: "./fonts/roboto/latin.woff2", weight: "500", style: "normal" },
    { path: "./fonts/roboto/latin.woff2", weight: "700", style: "normal" },
  ],
  variable: "--font-sans",
  display: "swap",
});
