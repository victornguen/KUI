import {
  ApartmentOutlined,
  AppstoreOutlined,
  ClusterOutlined,
  CodeOutlined,
  DatabaseOutlined,
  ApiOutlined,
  FileTextOutlined,
  SafetyOutlined,
  TeamOutlined,
} from '@ant-design/icons';
import { Layout, Menu, Select } from 'antd';
import { Link, Navigate, Outlet, useLocation, useNavigate } from 'react-router-dom';

import { useAddons } from '../addons/useAddons';
import { useCluster, useClusters } from '../cluster/useCluster';
import styles from './AppLayout.module.css';

const SECTIONS = [
  { key: 'overview', label: 'Brokers', icon: <ClusterOutlined /> },
  { key: 'topics', label: 'Topics', icon: <DatabaseOutlined /> },
  { key: 'groups', label: 'Consumer groups', icon: <TeamOutlined /> },
  { key: 'schemas', label: 'Schemas', icon: <FileTextOutlined />, needs: 'schemaRegistry' },
  { key: 'connect', label: 'Kafka Connect', icon: <ApiOutlined />, needs: 'connect' },
  { key: 'ksql', label: 'ksqlDB', icon: <CodeOutlined />, needs: 'ksqldb' },
  { key: 'security', label: 'Security', icon: <SafetyOutlined /> },
] as const;

export function ClusterLayout() {
  const { cluster, info } = useCluster();
  const clusters = useClusters();
  const navigate = useNavigate();
  const location = useLocation();
  const base = `/clusters/${encodeURIComponent(cluster)}`;
  const [first = '', second = ''] = location.pathname.slice(base.length + 1).split('/');
  // An addon's menu key is addons/<name>; other sections are their first segment.
  const section = first === 'addons' ? `addons/${second}` : first;
  const addons = useAddons(cluster);
  const allAddons = useAddons();

  return (
    <Layout className={styles.body}>
      <Layout.Sider width={220} theme="light" className={styles.sider}>
        <Select
          aria-label="Cluster"
          style={{ width: 'calc(100% - 24px)', margin: 12 }}
          value={cluster}
          loading={clusters.isLoading}
          suffixIcon={<ApartmentOutlined />}
          options={(clusters.data ?? []).map((item) => ({ value: item.name, label: item.name }))}
          onChange={(next) => {
            const addon = allAddons.find((item) => `addons/${item.name}` === section);
            const keep = addon ? addon.clusters.length === 0 || addon.clusters.includes(next) : true;
            navigate(`/clusters/${encodeURIComponent(next)}/${keep && section ? section : 'topics'}`);
          }}
        />
        <Menu
          mode="inline"
          style={{ borderInlineEnd: 'none' }}
          selectedKeys={[section || 'topics']}
          items={[
            ...SECTIONS.filter((item) => !('needs' in item) || info?.[item.needs]).map((item) => ({
              key: item.key,
              icon: item.icon,
              label: <Link to={`${base}/${item.key}`}>{item.label}</Link>,
            })),
            ...addons.map((addon) => ({
              key: `addons/${addon.name}`,
              icon: <AppstoreOutlined />,
              label: <Link to={`${base}/addons/${encodeURIComponent(addon.name)}`}>{addon.title}</Link>,
            })),
          ]}
        />
      </Layout.Sider>
      <Layout.Content className={styles.content}>
        <Outlet />
      </Layout.Content>
    </Layout>
  );
}

/** "/" and "/clusters" open the first cluster. */
export function FirstCluster() {
  const clusters = useClusters();
  const first = clusters.data?.[0]?.name;
  if (clusters.isError) return <div className={styles.content}>Failed to load clusters: {clusters.error.message}</div>;
  if (!first) return null;
  return <Navigate to={`/clusters/${encodeURIComponent(first)}/topics`} replace />;
}
