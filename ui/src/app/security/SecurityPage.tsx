import { Tabs, Typography } from 'antd';
import { useSearchParams } from 'react-router-dom';

import { AclsTab } from './AclsTab';
import { QuotasTab } from './QuotasTab';
import { UsersTab } from './UsersTab';

export function SecurityPage() {
  const [params, setParams] = useSearchParams();
  return (
    <>
      <Typography.Title level={3}>Security</Typography.Title>
      <Tabs
        activeKey={params.get('tab') ?? 'acls'}
        onChange={(tab) => {
          setParams({ tab }, { replace: true });
        }}
        items={[
          { key: 'acls', label: 'ACLs', children: <AclsTab /> },
          { key: 'users', label: 'SCRAM users', children: <UsersTab /> },
          { key: 'quotas', label: 'Quotas', children: <QuotasTab /> },
        ]}
      />
    </>
  );
}
