import { redirect } from "next/navigation";

export default function LegacyAlertsRedirectPage() {
  redirect("/bn/alerts");
}
