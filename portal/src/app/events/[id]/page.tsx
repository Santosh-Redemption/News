import { redirect } from "next/navigation";

interface LegacyEventDetailRedirectProps {
  params: Promise<{ id: string }>;
}

export default async function LegacyEventDetailRedirectPage({
  params,
}: LegacyEventDetailRedirectProps) {
  const { id } = await params;
  redirect(`/bn/events/${id}`);
}
