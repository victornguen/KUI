import { Navigate, Route, Routes, useParams } from 'react-router-dom';

import { AddonPage } from './addons/AddonPage';
import { OverviewPage } from './cluster/OverviewPage';
import { ConnectorPage } from './connect/ConnectorPage';
import { ConnectPage } from './connect/ConnectPage';
import { KsqlPage } from './ksql/KsqlPage';
import { GroupPage } from './groups/GroupPage';
import { GroupsPage } from './groups/GroupsPage';
import { TopicPage } from './kafka/TopicPage';
import { TopicsPage } from './kafka/TopicsPage';
import { AppLayout } from './layout/AppLayout';
import { ClusterLayout, FirstCluster } from './layout/ClusterLayout';
import { NotFoundPage } from './pages/NotFoundPage';
import { SchemasPage } from './schemas/SchemasPage';
import { SecurityPage } from './security/SecurityPage';
import { SubjectPage } from './schemas/SubjectPage';

/** Links from before version 0.2 keep working. */
function LegacyTopic() {
  const { cluster = '', topic = '' } = useParams();
  return <Navigate to={`/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}`} replace />;
}

export function App() {
  return (
    <Routes>
      <Route element={<AppLayout />}>
        <Route index element={<FirstCluster />} />
        <Route path="clusters" element={<FirstCluster />} />
        <Route path="kafka" element={<FirstCluster />} />
        <Route path="kafka/:cluster/:topic" element={<LegacyTopic />} />
        <Route path="clusters/:cluster" element={<ClusterLayout />}>
          <Route index element={<Navigate to="topics" replace />} />
          <Route path="overview" element={<OverviewPage />} />
          <Route path="topics" element={<TopicsPage />} />
          <Route path="topics/:topic" element={<TopicPage />} />
          <Route path="groups" element={<GroupsPage />} />
          <Route path="groups/:group" element={<GroupPage />} />
          <Route path="schemas" element={<SchemasPage />} />
          <Route path="schemas/:subject" element={<SubjectPage />} />
          <Route path="connect" element={<ConnectPage />} />
          <Route path="connect/:connect/:connector" element={<ConnectorPage />} />
          <Route path="ksql" element={<KsqlPage />} />
          <Route path="security" element={<SecurityPage />} />
          <Route path="addons/:name" element={<AddonPage />} />
        </Route>
        <Route path="*" element={<NotFoundPage />} />
      </Route>
    </Routes>
  );
}
