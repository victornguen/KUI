import { Result } from 'antd';
import { useParams } from 'react-router-dom';

import { useCluster } from '../cluster/useCluster';
import { useAddons } from './useAddons';
import styles from './AddonPage.module.css';

/** An addon's page in a same-origin frame; it learns the cluster from ?cluster=. */
export function AddonPage() {
  const { cluster } = useCluster();
  const { name = '' } = useParams();
  const addon = useAddons(cluster).find((item) => item.name === name);
  if (!addon) return <Result status="404" title="No such addon on this cluster" />;
  return (
    <iframe
      key={`${cluster}/${name}`}
      className={styles.frame}
      title={addon.title}
      src={`/addons/${encodeURIComponent(name)}/?cluster=${encodeURIComponent(cluster)}`}
    />
  );
}
