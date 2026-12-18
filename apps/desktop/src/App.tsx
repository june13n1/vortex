import React, { useEffect, useState } from 'react';
import { ActiveQueueView } from './components/ActiveQueueView';
import { AddDownloadModal } from './components/AddDownloadModal';
import { ArchiveView } from './components/ArchiveView';
import { LinkGrabberView } from './components/LinkGrabberView';
import { NavRail, type AppView } from './components/NavRail';
import { SettingsView } from './components/SettingsView';
import { SpeedGraphsView } from './components/SpeedGraphsView';
import { StatusBar } from './components/StatusBar';
import { downloadStore } from './store/downloadStore';

export const App: React.FC = () => {
  const [activeView, setActiveView] = useState<AppView>('queue');
  const [addModalOpen, setAddModalOpen] = useState(false);

  useEffect(() => {
    return downloadStore.init();
  }, []);

  return (
    <div className="h-screen w-screen overflow-hidden flex flex-col bg-dark-surface text-dark-on-surface">
      <div className="flex-1 min-h-0 flex flex-col lg:flex-row">
        <NavRail activeView={activeView} onSelectView={setActiveView} />

        <main className="flex-1 min-w-0 min-h-0 flex flex-col">
          {activeView === 'queue' && (
            <ActiveQueueView
              onOpenAddModal={() => setAddModalOpen(true)}
              onNavigate={setActiveView}
            />
          )}
          {activeView === 'grabber' && (
            <LinkGrabberView onQueuedSuccess={() => setActiveView('queue')} />
          )}
          {activeView === 'graphs' && <SpeedGraphsView />}
          {activeView === 'archive' && <ArchiveView />}
          {activeView === 'settings' && <SettingsView />}
        </main>
      </div>

      <StatusBar />

      <AddDownloadModal
        open={addModalOpen}
        onClose={() => setAddModalOpen(false)}
      />
    </div>
  );
};

export default App;
