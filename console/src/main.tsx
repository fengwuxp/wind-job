import React from 'react';
import ReactDOM from 'react-dom/client';
import { ConfigProvider } from 'antd';
import zhCN from 'antd/locale/zh_CN';
import App from './App';
import './styles.css';

ReactDOM.createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <ConfigProvider
      locale={zhCN}
      theme={{
        token: {
          colorBgBase: '#FFFFFF',
          colorPrimary: '#175B78',
          colorInfo: '#175B78',
          colorSuccess: '#136C4E',
          colorWarning: '#B87A19',
          colorError: '#B42318',
          colorTextBase: '#142033',
          colorBgContainer: '#FFFFFF',
          colorBgElevated: '#FFFFFF',
          colorSuccessBg: '#E6F5EF',
          colorSuccessBorder: '#9FD6C2',
          colorInfoBg: '#E7F2F7',
          colorInfoBorder: '#A9D0E2',
          colorWarningBg: '#FDF5E6',
          colorWarningBorder: '#F2CE8D',
          colorErrorBg: '#FDECEC',
          colorErrorBorder: '#F5B5B0',
          borderRadius: 6,
          controlHeight: 34,
          fontSize: 14,
          fontFamily: '"PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif',
        },
        components: {
          Modal: {
            contentBg: '#FFFFFF',
            headerBg: '#FFFFFF',
            footerBg: '#FFFFFF',
          },
          Drawer: {
            colorBgElevated: '#FFFFFF',
          },
          Select: {
            colorBgElevated: '#FFFFFF',
            selectorBg: '#FFFFFF',
          },
        },
      }}
    >
      <App />
    </ConfigProvider>
  </React.StrictMode>,
);
