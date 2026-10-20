const { contextBridge, ipcRenderer } = require('electron');

contextBridge.exposeInMainWorld('electronAPI', {
  // Выбор папки для конспектов
  chooseFolder: () => ipcRenderer.invoke('dialog:choose-folder'),

  // Сохранение конспекта в выбранную папку
  saveNote: (folderPath, fileName, content) =>
    ipcRenderer.invoke('notes:save', {
      folderPath,
      fileName,
      content
    })
});