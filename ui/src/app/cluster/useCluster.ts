import { useQuery } from '@tanstack/react-query';
import { useParams } from 'react-router-dom';

import { fetchClusters } from '../api/kafka-api';
import type { Role } from '../api/schemas';

const RANK: Record<Role, number> = { viewer: 1, producer: 2, admin: 3 };

export function useClusters() {
  return useQuery({ queryKey: ['clusters'], queryFn: fetchClusters, staleTime: 60_000 });
}

/** The cluster of the current route and what the user may do on it. */
export function useCluster() {
  const { cluster = '' } = useParams();
  const clusters = useClusters();
  const info = clusters.data?.find((item) => item.name === cluster);
  const role = info?.role ?? 'viewer';
  return { cluster, role, info, can: (need: Role) => RANK[role] >= RANK[need] };
}
