import { redirect } from "next/navigation";

interface LegacyClusterRedirectProps {
  params: Promise<{ id: string }>;
}

export default async function LegacyClusterRedirectPage({
  params,
}: LegacyClusterRedirectProps) {
  const { id } = await params;
  redirect(`/bn/cluster/${id}`);
}
