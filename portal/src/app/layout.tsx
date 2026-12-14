import type { Metadata } from "next";
import {
  Anek_Bangla,
  Bitter,
  JetBrains_Mono,
  Public_Sans,
  Tiro_Bangla,
} from "next/font/google";
import "./globals.css";

const tiroBangla = Tiro_Bangla({
  variable: "--font-bn-serif",
  weight: ["400"],
  style: ["normal", "italic"],
  subsets: ["bengali", "latin"],
  display: "swap",
});

const bitter = Bitter({
  variable: "--font-latin-serif",
  weight: ["500", "600", "700", "800"],
  subsets: ["latin"],
  display: "swap",
});

const anekBangla = Anek_Bangla({
  variable: "--font-bn-sans",
  weight: ["400", "500", "600", "700"],
  subsets: ["bengali", "latin"],
  display: "swap",
});

const publicSans = Public_Sans({
  variable: "--font-latin-sans",
  weight: ["400", "500", "600", "700"],
  subsets: ["latin"],
  display: "swap",
});

const jetbrainsMono = JetBrains_Mono({
  variable: "--font-mono-raw",
  weight: ["400", "500", "600"],
  subsets: ["latin"],
  display: "swap",
});

export const metadata: Metadata = {
  title: "Aparajeyo News Intelligence | অপরাজেয় সংবাদ বিশ্লেষণ",
  description:
    "Bilingual Bangladesh news intelligence engine with equal-weight Corroboration Index, factual outlet scope provenance, and interactive event traceback.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html
      lang="bn"
      className={`${tiroBangla.variable} ${bitter.variable} ${anekBangla.variable} ${publicSans.variable} ${jetbrainsMono.variable}`}
    >
      <body className="min-h-screen bg-[var(--bg-canvas)] text-[var(--ink-primary)] antialiased">
        {children}
      </body>
    </html>
  );
}
