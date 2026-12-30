const plugin = require("tailwindcss/plugin");
import type { Config } from "tailwindcss";
import defaultColors from "tailwindcss/colors";
import resolveConfig from "tailwindcss/resolveConfig";

export type DefaultColors = typeof defaultColors;

const colors = {
  accent: {
    "100": "#FFCCBC",
    "200": "#FFAB91",
    "300": "#FF8A65",
    "400": "#FF7043",
    "500": "#FF5722",
    "600": "#F4511E",
    "700": "#E64A19",
    "800": "#D84315",
    "900": "#BF360C",
  },
  light: {
    "50": "#fff9f2",
    "100": "#f9f0e7",
    "200": "#efe6de",
    "300": "#dad3cb",
    "400": "#b2aca5",
    "500": "#837e7a",
    "600": "#575451",
    "700": "#383634",
    "800": "#21201f",
    "900": "#1a1918",
    "950": "#151414",
    "1000": "#0D0C0C",
  },
};

export type Colors = typeof colors;

const config: Config = {
  darkMode: "class",
  important: true,
  content: [
    "./components/**/*.{js,ts,jsx,tsx,mdx}",
    "./app/**/*.{js,ts,jsx,tsx,mdx}",
    "./context/**/*.{js,ts,jsx,tsx,mdx}",
    "./utils/**/*.{js,ts,jsx,tsx,mdx}",
  ],
  theme: {
    extend: {
      colors,
      // The Extended families (styles/fonts-extended.css) cover only non-Latin
      // characters. They come first because each variable ends in a system
      // fallback, which would otherwise claim those characters.
      fontFamily: {
        mono: ['"IBM Plex Mono Extended"', "var(--font-mono)"],
        serif: ['"Aleo Extended"', "var(--font-serif)"],
        sans: ['"Roboto Extended"', "var(--font-sans)"],
      },
      backgroundImage: {
        "gradient-radial": "radial-gradient(var(--tw-gradient-stops))",
        "gradient-conic":
          "conic-gradient(from 180deg at 50% 50%, var(--tw-gradient-stops))",
      },
      textShadow: {
        sm: "0 0.063rem 0.5rem rgba(0,0,0,0.4)",
        DEFAULT: "0 0 1rem rgba(0,0,0,0.8)",
        lg: "0 0 1.5rem rgba(0,0,0,0.8)",
      },
      textHighlight: {
        sm: "0 0 0.063rem 0.5rem rgba(255,255,255,0.5)",
        DEFAULT: "0 0 1rem rgba(255,255,255,0.5)",
        lg: "0 0 1.5rem rgba(255,255,255,0.55)",
      },
      keyframes: {
        // This keyframe is the ONLY source of a default skeleton's
        // background-color. `important: true` below means any static bg-*
        // utility would carry !important and beat the animation outright,
        // so skeletonTokens deliberately sets none — see the long note
        // there before adding one back.
        //
        // 0%/100% is the resting fill, light-800, at 1.13:1 against a Card
        // (bg-light-950); 50% peaks at light-700, 1.53:1. These are the
        // values this keyframe originally shipped with: the colour choice
        // was right all along, and the reports of an invisible pulse were
        // the !important override described above, not the palette. With
        // the pulse actually rendering, the motion carries the signal and
        // the fill can stay this restrained.
        //
        // Tailwind's opacity-based `animate-pulse` is wrong here — it
        // would fade the fill out entirely for half of every period.
        "skeleton-pulse": {
          "0%, 100%": { backgroundColor: colors.light["800"] },
          "50%": { backgroundColor: colors.light["700"] },
        },
      },
      animation: {
        "skeleton-pulse": "skeleton-pulse 2s ease-in-out infinite",
      },
    },
  },
  plugins: [
    // @ts-ignore
    plugin(function ({ matchUtilities, theme }) {
      matchUtilities(
        {
          // @ts-ignore
          "text-shadow": (value) => ({
            textShadow: value,
          }),
        },
        { values: theme("textShadow") }
      );
    }),
  ],
};

export default config;

const tw = resolveConfig(config);

export const { theme } = tw as unknown as {
  theme: (typeof tw)["theme"] & { colors: DefaultColors & Colors };
};
