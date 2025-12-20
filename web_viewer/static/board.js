// Auto Refresh Interval
const refreshIntervalMs = 1000;

// Convert timestamp into human friendly string
function formatTimestamp(Timestamp) {
  if (Timestamp == null) return '';
  return new Date(Timestamp * 1000).toLocaleTimeString();
}

// Populate table with row data
function fillTable(tableId, tableRows, directionKey) {
  const tableBodyElement = document.querySelector(`#${tableId} tbody`);
  tableBodyElement.innerHTML = '';

  for (const rowData of tableRows) {
    const tableRowElement = document.createElement('tr');

    const directionValue = directionKey ? (rowData[directionKey] || '') : '';

    tableRowElement.innerHTML = `
      <td>${rowData.train_id || ''}</td>
      <td>${formatTimestamp(rowData.planned)}</td>
      <td>${formatTimestamp(rowData.actual)}</td>
      ${directionKey ? `<td>${directionValue}</td>` : ''}
      <td>${rowData.status || ''}</td>
    `;

    tableBodyElement.appendChild(tableRowElement);
  }
}

// Get available stations and put into station selector
async function loadStations() {
  const response = await fetch('/api/stations');
  const jsonData = await response.json();
  const stationsList = jsonData.stations || [];

  const stationPickerSelect = document.getElementById('stationPicker');
  stationPickerSelect.innerHTML = '';

  for (const stationId of stationsList) {
    const optionElement = document.createElement('option');
    optionElement.value = stationId;
    optionElement.textContent = stationId;
    stationPickerSelect.appendChild(optionElement);
  }

  stationPickerSelect.onchange = refreshBoard;

  if (stationsList.length > 0) {
    stationPickerSelect.value = stationsList[0];
    refreshBoard();
  }
}

// Update table to whichever station is being viewed
async function refreshBoard() {
  const stationPickerSelect = document.getElementById('stationPicker');
  const selectedStationId = stationPickerSelect.value;
  if (!selectedStationId) return;

  const response = await fetch(`/api/station/${encodeURIComponent(selectedStationId)}/board`);
  const boardData = await response.json();

  // Arrivals include "from"
  fillTable('arrivalsTable', boardData.arrivals || [], 'from');

  // Departures include "to"
  fillTable('departuresTable', boardData.departures || [], 'to');
}

// Load stations on launch
loadStations();

// Auto refresh board
setInterval(refreshBoard, refreshIntervalMs);