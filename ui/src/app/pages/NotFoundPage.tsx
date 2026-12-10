import { Result } from 'antd';
import { Link } from 'react-router-dom';

export function NotFoundPage() {
  return (
    <Result
      status="404"
      title="Page not found"
      subTitle="Check the address."
      extra={<Link to="/kafka">To topics</Link>}
    />
  );
}
