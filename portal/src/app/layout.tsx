import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "Aparajeyo News Intelligence | অপরাজেয় সংবাদ বিশ্লেষণ",
  description:
    "Bilingual Bangladesh news intelligence engine with multi-tier trust scoring, claim-level verbatim provenance, and interactive event traceback.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="bn" className="dark">
      <body className="min-h-screen bg-[#111214] text-[#f5f6f8] antialiased">
        {children}
      </body>
    </html>
  );
}
