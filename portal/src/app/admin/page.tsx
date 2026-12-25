import type { Metadata } from "next";
import { AdminEventsWorkbench } from "@/components/admin/AdminEventsWorkbench";

export const metadata: Metadata = {
  title: "Admin — Developing Situations | Aparajeyo",
  robots: { index: false, follow: false },
};

export default function AdminPage() {
  return <AdminEventsWorkbench />;
}
