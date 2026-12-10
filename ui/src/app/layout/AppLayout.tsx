import { useQuery } from '@tanstack/react-query';
import { Button, Layout, Space, Typography, theme } from 'antd';
import { Link, Outlet } from 'react-router-dom';

import { fetchMe } from '../api/kafka-api';
import styles from './AppLayout.module.css';

export function AppLayout() {
  const { token } = theme.useToken();
  const me = useQuery({ queryKey: ['me'], queryFn: fetchMe, staleTime: Infinity });
  const user = me.data?.name ?? me.data?.email;

  return (
    <Layout className={styles.shell}>
      <Layout.Header className={styles.header}>
        <Link className={styles.brand} to="kafka">
          KUI
        </Link>
        <span className={styles.spacer} />
        {me.data?.authEnabled && (
          <Space>
            {user && <Typography.Text style={{ color: token.colorTextLightSolid }}>{user}</Typography.Text>}
            <Button size="small" href="/auth/logout">
              Log out
            </Button>
          </Space>
        )}
      </Layout.Header>
      <Layout.Content className={styles.content}>
        <Outlet />
      </Layout.Content>
    </Layout>
  );
}
