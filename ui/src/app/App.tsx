import { Navigate, Route, Routes } from 'react-router-dom';

import { AppLayout } from './layout/AppLayout';
import { KafkaPage } from './kafka/KafkaPage';
import { TopicPage } from './kafka/TopicPage';
import { NotFoundPage } from './pages/NotFoundPage';

export function App() {
  return (
    <Routes>
      <Route element={<AppLayout />}>
        <Route index element={<Navigate to="kafka" replace />} />
        <Route path="kafka">
          <Route index element={<KafkaPage />} />
          <Route path=":cluster/:topic" element={<TopicPage />} />
        </Route>
        <Route path="*" element={<NotFoundPage />} />
      </Route>
    </Routes>
  );
}
