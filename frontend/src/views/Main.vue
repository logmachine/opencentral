<script setup>
import { ref, reactive, computed, onBeforeUnmount, shallowRef, watch } from 'vue'
import { useVirtualizer } from '@tanstack/vue-virtual'
import { useRoute } from 'vue-router'
import router from '@/router'
import { io } from 'socket.io-client'
import { globals } from '@/stores/global'
import { apiDelete, apiGet, apiPost, apiPut } from '@/stores/api'
import { auth } from '@/stores/auth'
import { useDialog } from '@/components/useDialog'
import { addToast } from '@/components/Toast.vue'

const apiUrl = new URL(globals.apiUrl)
const route = useRoute()
const dialog = useDialog()

const sidebarVisible = ref(true)
const selectedUser = ref(null)
const roomInfo = ref(null)
const shareUsername = ref('')
const shareCanWrite = ref(false)
const showSettings = ref(false)
const viewers = ref([])
const roomUsage = ref(null)
const usageLoading = ref(false)
const usageError = ref('')
const filter = ref({
  module: '',
  timestamp: '',
  message: ''
})

const socket = io(apiUrl.origin, {
  path: apiUrl.pathname.replace(/\/+$/, '') + '/socket.io',
  transports: ['websocket', 'polling'],
  withCredentials: true,
})

const buffer = shallowRef([])
const users = computed(() => {
  const result = Object.create(null)
  for (const log of buffer.value) {
    const name = log.username
    result[name] ??= { name, avatar: log.avatar_url, logs: [] }
    result[name].logs.push(log)
  }
  return result
})
const cursor = ref(null)
const history = ref(false)
const loading = ref(false)
const limit = 2000
const pending = new Map()
let flushTimer
let generation = 0
let activeRoom

function resetBuffer() {
  generation++
  clearTimeout(flushTimer)
  flushTimer = null
  pending.clear()
  buffer.value = []
  cursor.value = null
  history.value = false
  loading.value = false
}

function replaceRows(rows) {
  buffer.value = rows
  if (!users.value[selectedUser.value]) selectedUser.value = rows[0]?.username ?? null
}

function normalize(row) {
  return { ...row, username: row.username || row.user || 'unknown', timestamp: new Date(row.timestamp) }
}

function flush() {
  clearTimeout(flushTimer)
  flushTimer = null
  if (!pending.size || history.value) return
  const merged = new Map(buffer.value.map(log => [log.id, log]))
  for (const [id, log] of pending) merged.set(id, log)
  pending.clear()
  const rows = Array.from(merged.values()).sort((a, b) => b.id - a.id)
  if (rows.length > limit) cursor.value = rows[limit - 1].id
  replaceRows(rows.slice(0, limit))
}

async function page(before = null) {
  if (loading.value || !activeRoom) return
  const version = generation
  loading.value = true
  if (!before) history.value = false
  try {
    const query = new URLSearchParams({ room_id: activeRoom, include_total: 'false' })
    if (before) query.set('before_id', before)
    const data = await apiGet('/logs?' + query)
    if (generation !== version) return
    history.value = Boolean(before)
    cursor.value = data.next_cursor
    if (before) {
      pending.clear()
      replaceRows(data.logs.map(normalize))
    } else {
      for (const row of data.logs) handleIncomingLog(row)
      flush()
    }
    if (viewport.value) viewport.value.scrollTop = 0
  } catch (err) {
    if (version === generation) addToast(err.message, { type: 'error' })
  } finally {
    if (version === generation) loading.value = false
  }
}

function removeUser(name) {
  for (const [id, log] of pending) if (log.username === name) pending.delete(id)
  replaceRows(buffer.value.filter(log => log.username !== name))
}

const logGroupStyles = {
  SUCCESS: 'bg-emerald-600',
  INFO: 'bg-blue-600',
  WARNING: 'bg-amber-600',
  ERROR: 'bg-red-600',
  DEBUG: 'bg-purple-600',
  DEFAULT: 'bg-gray-600'
}

// Computed filtered logs for current user
const filteredLogs = computed(() => {
  if (!selectedUser.value || !users.value[selectedUser.value]) return []
  
  const userLogs = users.value[selectedUser.value].logs
  const tsFilter = filter.value.timestamp ? new Date(filter.value.timestamp) : new Date(0)

  return userLogs.filter(log => {
    return (
      (!filter.value.module || log.module?.toLowerCase().includes(filter.value.module.toLowerCase())) &&
      (!filter.value.message || log.message?.toLowerCase().includes(filter.value.message.toLowerCase())) &&
      log.timestamp >= tsFilter
    )
  })
})

const usagePercent = computed(() => {
  const value = Number(roomUsage.value?.usage_percent ?? 0)
  if (!Number.isFinite(value)) return 0
  return Math.max(0, Math.min(100, value))
})

const collapsed = reactive(new Set())
const viewport = ref(null)
const rows = computed(() => {
  const groups = new Map()
  for (const log of filteredLogs.value) {
    if (!groups.has(log.level)) groups.set(log.level, [])
    groups.get(log.level).push(log)
  }
  return [...groups.keys()].sort().flatMap(level => {
    const entries = groups.get(level)
    return [{ header: true, level, count: entries.length, id: 'level:' + level },
      ...(collapsed.has(level) ? [] : entries)]
  })
})
const virtual = useVirtualizer(computed(() => {
  const list = rows.value
  return {
    count: list.length,
    getScrollElement: () => viewport.value,
    estimateSize: i => list[i].header ? 54 : 124,
    getItemKey: i => list[i].id,
    overscan: 5
  }
}))
const visible = computed(() => virtual.value.getVirtualItems()
  .map(item => ({ item, log: rows.value[item.index] })).filter(entry => entry.log))
function measure(el) {
  if (el) virtual.value.measureElement(el)
}
watch([selectedUser, filter], () => {
  if (viewport.value) viewport.value.scrollTop = 0
}, { deep: true })

function formatTimestamp(date) {
  return date.toLocaleString('en-US', {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: true
  })
}

async function joinRoom(roomId = null) {
  if (!roomId) {
    const { confirmed, data } = await dialog.input('Enter room ID to join:', [
      { label: "Room Name", type: "text", name: "room", id: "room_id", class: "rounded-full p-2 outline-none", placeholder: "Room ID", required: true, autofocus: true }
    ]);

    if (!confirmed || !data.room.trim()) return
    roomId = data.room.trim()
  }
  await router.push({ query: { room: roomId } })
  return roomId
}

async function loadRoom(useCache = true) {
  let cachedRoom = useCache ? route.query.room || localStorage.getItem('lastRoom') : null
  if (useCache && !cachedRoom && auth.state.user)
    cachedRoom = auth.state.user.username // Auto-join personal room if no room in query or cache

  const normalizedRoom = await joinRoom(cachedRoom);
  if (!normalizedRoom) return
  if (activeRoom && activeRoom !== normalizedRoom) socket.emit('leave', { room: activeRoom })
  resetBuffer()
  activeRoom = normalizedRoom
  viewers.value = []
  roomInfo.value = null
  roomUsage.value = null
  const version = generation
  try {
    const room = await apiGet(`/rooms/${encodeURIComponent(normalizedRoom)}`)
    if (version !== generation) return
    roomInfo.value = room
    const joined = await socket.timeout(5000).emitWithAck('join', { room: normalizedRoom })
    if (version !== generation) return
    if (joined?.status === 'error') throw new Error(joined.message)
    localStorage.setItem('lastRoom', normalizedRoom)
    await page()
  } catch (error) {
    if (version !== generation) return
    roomInfo.value = null
    roomUsage.value = null
    if (error.message.includes('Room not found')) {
      const { confirmed } = await dialog.confirm('The room you are trying to access does not exist. Do you want to create it?')
      router.push(confirmed ? { name: 'profile', query: { action: 'create', key: 'room', value: normalizedRoom } } : { query: {} })
    } else {
      addToast(error.message || 'Could not load room details', { type: 'error', duration: 5000 })
    }
  }
}

function formatBytes(bytes) {
  const value = Number(bytes || 0)
  if (!Number.isFinite(value) || value <= 0) return '0 B'
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  const idx = Math.min(Math.floor(Math.log(value) / Math.log(1024)), units.length - 1)
  const scaled = value / Math.pow(1024, idx)
  return `${scaled >= 10 ? scaled.toFixed(0) : scaled.toFixed(1)} ${units[idx]}`
}


function openSettings() {
  showSettings.value = true
}

async function updateVisibility(visibility) {
  if (!route.query.room) {
    return
  }
  try {
    const payload = await apiPut(`/rooms/${encodeURIComponent(route.query.room)}/visibility`, { visibility })
    roomInfo.value = payload.room || roomInfo.value
  } catch (error) {
    addToast(error.message || 'Could not update visibility', { type: 'error', duration: 5000 })
  }
}

async function shareRoom() {
  if (!route.query.room || !shareUsername.value.trim()) {
    return
  }
  try {
    const payload = await apiPost(`/rooms/${encodeURIComponent(route.query.room)}/share`, {
      username: shareUsername.value.trim(),
      can_write: shareCanWrite.value,
    })
    roomInfo.value = payload.room || roomInfo.value
    shareUsername.value = ''
    shareCanWrite.value = false
  } catch (error) {
    addToast(error.message || 'Could not share room', { type: 'error', duration: 5000 })
  }
}

async function unshareRoom(username) {
  if (!route.query.room || !username) {
    return
  }
  try {
    const payload = await apiDelete(`/rooms/${encodeURIComponent(route.query.room)}/share/${encodeURIComponent(username)}`)
    roomInfo.value = payload.room || roomInfo.value
  } catch (error) {
    addToast(error.message || 'Could not unshare room', { type: 'error', duration: 5000 })
  }
}

function selectUser(userName) {
  selectedUser.value = userName
}

function handleIncomingLog(log) {
  if (history.value || (log.room && log.room !== activeRoom)) return
  pending.set(log.id, normalize(log))
  if (pending.size > limit) pending.delete(pending.keys().next().value)
  flushTimer ??= setTimeout(flush, 50)
}

async function sendATestLog() {
  /* if (!route.query.room) {
    addToast('Please join a room first to send a test log', { type: 'warning', duration: 5000 })
    return
  } */

  const { confirmed, data } = await dialog.input('Send a test log', [
    { type: 'select', options: ['SUCCESS', 'INFO', 'WARNING', 'ERROR', 'DEBUG'], label: 'Log Level', name: 'level', id: 'log_level', class: 'rounded-full p-2 outline-none', required: true, autofocus: true },
    { label: "Message", type: "text", name: "message", id: "log_message", class: "rounded-full p-2 outline-none", placeholder: "Log message", required: true, autofocus: true }
  ])

  if (!confirmed) return;
  const { level, message } = data;

  const destination = activeRoom

  socket.emit('log', {
    room: destination,
    data: {
      user: auth.state.user?.username || 'test_user',
      level, message,
      module: 'TestModule',
      timestamp: new Date().toISOString()
    }
  }, (response) => {
    if (response?.status !== 'queued') {
      addToast(response?.message || 'Failed to send test log', { type: 'error', duration: 5000 })
    } else {
      handleIncomingLog({
        id: response.id,
        room: destination,
        user: auth.state.user?.username || 'test_user',
        level, message,
        module: 'TestModule',
        timestamp: new Date()
      })
      addToast('Test log sent successfully', { type: 'success', duration: 3000 })
    }
  })
}

function clearLogs() {
  const username = auth.state.user?.username
  if (!selectedUser.value || !users.value[selectedUser.value] || !users.value[username]) return

  dialog.confirm(`Are you sure you want to clear all logs for ${username}? This action cannot be undone.`).then(({ confirmed }) => {
    if (!confirmed) return
    socket.emit('clear_logs', route.query.room, (response) => {
      if (response?.status !== 'success') {
        addToast(response?.message || 'Failed to clear logs', { type: 'error', duration: 5000 })
      } else {
        removeUser(username)
        addToast(`Your logs have been cleared successfully`, { type: 'success', duration: 3000 })
      }
    })
  })
}

function copyToClipboard(text, event) {
  const button = event.currentTarget
  button.textContent = '✅ Copied'
  button.classList.add('bg-green-100', 'text-green-800')
  navigator.clipboard.writeText(text)
  setTimeout(() => {
    button.classList.remove('bg-green-100', 'text-green-800')
    button.textContent = '📋 Copy'
  }, 3000);
}

// Socket Setup
socket.on('connect', () => loadRoom())
onBeforeUnmount(() => {
  generation++
  clearTimeout(flushTimer)
  socket.disconnect()
})

socket.on('log', handleIncomingLog)
socket.on('room:presence', (payload) => {
  if (payload.room === activeRoom) viewers.value = payload.viewers || []
})

socket.on('error', (errorText) => {
  addToast(errorText || 'Room operation failed', { type: 'error', duration: 5000 })
  if (errorText.includes('not found')) {
    dialog.confirm('The room you are trying to access does not exist. Do you want to create it?').then(({ confirmed }) => {
      if (confirmed) {
        router.push({ name: 'profile', query: { action: 'create', key: 'room', value: route.query.room } })
      }
    })
  }
})

socket.on('logs_cleared', (data) => {
  const { room, username } = data
  if (room === activeRoom) {
    removeUser(username)
    addToast(`Logs for ${username} have been cleared`, { type: 'info', duration: 3000 })
  }
})

if (!auth.state.loaded) {
  auth.bootstrapSession()
}
</script>

<template>
  <div class="flex flex-col md:flex-row h-[calc(100vh-70px)] bg-slate-50 dark:bg-slate-950 overflow-hidden font-sans text-slate-900 dark:text-slate-100">
    <!-- Sidebar -->
    <aside
      class="fixed md:relative z-30 md:z-auto h-full bg-white dark:bg-slate-900 transition-all duration-300 overflow-y-auto"
      :class="[
        sidebarVisible ? 'translate-x-0' : '-translate-x-full md:translate-x-0',
        'w-72 md:w-80'
      ]"
    >
      <div class="p-6 border-b border-slate-100 dark:border-slate-800 flex items-center justify-between">
        <h2 class="font-bold text-xl tracking-tight">Stream</h2>
        <button @click="sidebarVisible = false" class="block md:hidden p-2 hover:bg-slate-100 dark:hover:bg-slate-800 rounded-full border border-slate-200 dark:border-slate-700">
          Close
        </button>
      </div>

      <div class="flex-1 overflow-y-auto p-4 space-y-2">
        <div 
          v-for="user in Object.values(users)" 
          :key="user.name"
          @click="selectUser(user.name)"
          :class="[
            'group flex items-center gap-4 p-3 rounded-2xl cursor-pointer transition-all',
            selectedUser === user.name ? 'bg-indigo-50 dark:bg-indigo-500/10 ring-1 ring-indigo-500/20' : 'hover:bg-slate-50 dark:hover:bg-slate-800/50'
          ]"
        >
          <div class="relative">
            <img :src="user.avatar" alt="Avatar" class="w-10 h-10 rounded-full object-cover border border-slate-300 dark:border-slate-700">
            <span class="absolute bottom-0 right-0 w-3 h-3 bg-emerald-500 border-2 border-white dark:border-slate-900 rounded-full"></span>
          </div>
          <div class="min-w-0">
            <p class="font-semibold truncate">{{ user.name }}</p>
            <p class="text-xs text-slate-500">{{ user.logs.length }} events</p>
          </div>
        </div>
      </div>
    </aside>

    <!-- Main -->
    <main class="flex-1 flex flex-col min-w-0 overflow-hidden">
      <header class="h-16 md:h-20 flex items-center justify-between px-8 bg-white/80 dark:bg-slate-900/80 backdrop-blur-md border-b border-slate-200 dark:border-slate-800 z-10">
        <div class="flex items-center gap-4">
          <button @click="sidebarVisible = !sidebarVisible" class="p-2 hover:bg-slate-100 dark:hover:bg-slate-800 rounded-lg">
            <svg class="w-5 h-5" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M4 6h16M4 12h16M4 18h16" /></svg>
          </button>
          <div>
            <h1 class="text-sm md:text-lg font-bold flex flex-wrap items-center gap-2">
              <span class="w-2 h-2 rounded-full bg-indigo-500 animate-pulse"></span>
              {{ route.query.room || 'No Room Selected' }}
            </h1>
            <div class="flex items-center gap-3 text-xs text-slate-500 font-medium">
              <span class="flex items-center gap-1">
                <svg class="w-3 h-3" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path d="M15 12a3 3 0 11-6 0 3 3 0 016 0z" /><path d="M2.458 12C3.732 7.943 7.523 5 12 5c4.478 0 8.268 2.943 9.542 7-1.274 4.057-5.064 7-9.542 7-4.477 0-8.268-2.943-9.542-7z" /></svg>
                {{ viewers.length }} watching
              </span>
              <span class="px-2 py-0.5 rounded bg-slate-100 dark:bg-slate-800 uppercase tracking-widest text-[10px]">
                {{ roomInfo?.visibility || 'private' }}
              </span>
            </div>
          </div>
        </div>

        <div class="flex items-center gap-3">
          <button @click="loadRoom(false)" class="px-4 py-2 bg-slate-900 dark:bg-white dark:text-slate-900 text-white rounded-xl text-sm font-bold hover:scale-105 transition-transform">
            {{ route.query.room ? 'Switch Room' : 'Join Room' }} 
          </button>
          <button @click="openSettings" class="p-2 border border-slate-200 dark:border-slate-700 rounded-xl hover:bg-slate-50 dark:hover:bg-slate-800">
             <svg viewBox="0 0 24 24" class="w-5 h-5 text-slate-600 dark:fill-gray-300 fill-gray-700 dark:stroke-gray-300 stroke-gray-700" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
              <path d="M12 6V4m0 2a2 2 0 100 4m0-4a2 2 0 110 4m-6 8a2 2 0 100-4m0 4a2 2 0 110-4m0 4v2m0-6V4m6 6v10m6-2a2 2 0 100-4m0 4a2 2 0 110-4m0 4v2m0-6V4" />
            </svg>
          </button>
        </div>
      </header>

      <section class="px-8 py-3 bg-slate-50 dark:bg-slate-950 border-b border-slate-200 dark:border-slate-800">
        <div class="flex flex-wrap items-center gap-3">
          <div class="relative flex-1 max-w-xs">
            <input v-model="filter.module" type="text" placeholder="Filter by module..." class="w-full pl-9 pr-4 py-2 bg-white dark:bg-slate-900 border border-slate-200 dark:border-slate-700 rounded-xl text-sm focus:ring-2 focus:ring-indigo-500 outline-none" />
            <svg class="w-4 h-4 absolute left-3 top-2.5 text-slate-400" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path d="M21 21l-6-6m2-5a7 7 0 11-14 0 7 7 0 0114 0z" /></svg>
          </div>
          <div class="relative flex-1 max-w-sm">
            <input v-model="filter.message" type="text" placeholder="Filter by log message..." class="w-full pl-9 pr-4 py-2 bg-white dark:bg-slate-900 border border-slate-200 dark:border-slate-700 rounded-xl text-sm focus:ring-2 focus:ring-indigo-500 outline-none" />
            <svg class="w-4 h-4 absolute left-3 top-2.5 text-slate-400" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path d="M8 16l2.879-2.879m0 0a3 3 0 104.243-4.242 3 3 0 00-4.243 4.242zM21 12a9 9 0 11-18 0 9 9 0 0118 0z" /></svg>
          </div>
          <div class="relative flex-1 max-w-sm">
            <input v-model="filter.timestamp" type="datetime-local" class="pl-9 pr-4 py-2 bg-white dark:bg-slate-900 border border-slate-200 dark:border-slate-700 rounded-xl text-sm outline-none" />
            <span class="w-4 h-4 absolute left-3 top-2 text-slate-400">>=</span>
          </div>
          <button v-if="history" @click="resetBuffer(); page()" :disabled="loading"
            class="text-indigo-600 font-semibold">Return to live</button>
          <button v-if="cursor" @click="page(cursor)" :disabled="loading"
            class="text-indigo-600 font-semibold">Older logs</button>
          <button @click="clearLogs" class="px-4 py-2 bg-red-600 text-white rounded-xl text-sm font-bold hover:bg-red-700 transition-colors">
            Clear Logs
          </button>
        </div>
      </section>

      <div v-if="selectedUser && users[selectedUser]" ref="viewport" data-log-viewport
        class="flex-1 min-h-0 overflow-y-auto px-6 py-1 bg-gray-50 dark:bg-gray-950">
        <div class="relative" :style="{ height: virtual.getTotalSize() + 'px' }">
          <div v-for="{ item, log } in visible" :key="item.key" :data-index="item.index"
            :ref="measure" class="absolute top-0 left-0 w-full pb-3"
            :style="{ transform: 'translateY(' + item.start + 'px)' }">
            <button v-if="log.header" :aria-expanded="!collapsed.has(log.level)"
              @click="collapsed.has(log.level) ? collapsed.delete(log.level) : collapsed.add(log.level)"
              class="flex w-full justify-between px-5 py-2 rounded-2xl text-white font-medium shadow-sm"
              :class="logGroupStyles[log.level] || logGroupStyles.DEFAULT">
              <span>{{ log.level }} Logs</span><span>{{ log.count }} entries</span>
            </button>
            <div v-else :data-log-id="log.id" class="break-words bg-white dark:bg-gray-900 rounded-2xl p-5 shadow-sm border border-gray-100 dark:border-gray-700">
                <div class="flex flex-col sm:flex-row sm:items-start justify-between gap-4">
                  <div class="flex-1">
                    <div class="flex items-center gap-3 mb-3">
                      <div class="text-xs font-mono bg-gray-100 dark:bg-gray-800 px-3 py-1 rounded-full text-gray-600 dark:text-gray-400">
                        {{ log.module || 'unknown' }}
                      </div>
                      <div class="text-xs text-gray-500 dark:text-gray-400 font-medium">
                        {{ formatTimestamp(log.timestamp) }}
                      </div>
                    </div>

                    <p class="text-gray-800 dark:text-gray-200 leading-relaxed">
                      {{ log.message }}
                    </p>
                    <details v-if="log.context && Object.keys(log.context).length" :key="log.id">
                      <summary class="cursor-pointer text-sm">Context</summary>
                      <pre class="whitespace-pre-wrap text-xs">{{ JSON.stringify(log.context, null, 2) }}</pre>
                    </details>
                  </div>

                  <button 
                    @click="copyToClipboard(log.message, $event)"
                    class="text-xs px-3 py-1.5 bg-gray-100 hover:bg-gray-200 dark:bg-gray-800 dark:hover:bg-gray-700 rounded-xl transition-colors flex items-center gap-1 text-gray-600 dark:text-gray-400"
                  >
                    📋 Copy
                  </button>
                </div>
            </div>
          </div>
        </div>

        <div v-if="filteredLogs.length === 0" class="text-center py-20 text-gray-500">
          <p class="text-6xl mb-4">🔍</p>
          <p class="mb-4">No logs match your current filters</p>
          <button @click="sendATestLog" class="bg-indigo-600 text-white px-4 py-2 rounded-xl font-bold hover:bg-indigo-700 transition-colors">
            Send a test log
          </button>
        </div>
      </div>

      <div v-if="Object.keys(users).length === 0" class="flex-1 flex flex-col gap-4 items-center justify-center text-gray-400">
        <div class="text-center">
          <p class="text-7xl mb-6">👻</p>
          <p class="text-xl">No users have sent logs yet</p>
        </div>
        <button @click="sendATestLog" class="bg-indigo-600 text-white px-4 py-2 rounded-xl font-bold hover:bg-indigo-700 transition-colors">
          Send a test log
        </button>
      </div>

      <!-- Empty State -->
      <div v-else-if="!selectedUser" class="flex-1 flex items-center justify-center text-gray-400">
        <div class="text-center">
          <p class="text-7xl mb-6">📭</p>
          <p class="text-xl">Select a user to view their logs</p>
        </div>
      </div>
    </main>

    <transition name="slide">
      <aside v-if="showSettings" class="fixed inset-y-0 right-0 w-96 bg-white dark:bg-slate-900 shadow-2xl z-50 p-8 border-l border-slate-200 dark:border-slate-800 overflow-y-auto">
        <div class="flex items-center justify-between mb-8">
          <h2 class="text-xl font-bold">Room Settings</h2>
          <button @click="showSettings = false" class="text-slate-400 hover:text-slate-900">
            <svg class="w-5 h-5" fill="none" stroke="red" viewBox="0 0 24 24"><path d="M6 18L18 6M6 6l12 12" /></svg>
          </button>
        </div>
        
        <div class="space-y-6 mb-8">
          <div>
            <label class="text-xs font-bold uppercase text-slate-400 tracking-widest block mb-4">Manage Access</label>
            <div class="space-y-3">
              <input v-model="shareUsername" type="text" placeholder="Username" class="w-full px-4 py-3 bg-slate-50 dark:bg-slate-800 rounded-xl border-none outline-none focus:ring-2 focus:ring-indigo-500" />
              <div class="flex items-center justify-between">
                <span class="text-sm">Allow Write Access</span>
                <input v-model="shareCanWrite" type="checkbox" class="w-5 h-5 accent-indigo-600" />
              </div>
              <button @click="shareRoom" class="w-full py-3 bg-indigo-600 text-white rounded-xl font-bold shadow-lg shadow-indigo-600/20">Invite User</button>
            </div>
          </div>

          <div class="pt-6 border-t border-slate-100 dark:border-slate-800">
            <label class="text-xs font-bold uppercase text-slate-400 tracking-widest block mb-4">Visibility</label>
            <div class="grid grid-cols-2 gap-3">
              <button @click="updateVisibility('private')" :class="roomInfo?.visibility === 'private' ? 'bg-indigo-600 text-white' : 'bg-slate-100 dark:bg-slate-800'" class="py-3 rounded-xl text-sm font-bold transition-all">Private</button>
              <button @click="updateVisibility('public')" :class="roomInfo?.visibility === 'public' ? 'bg-indigo-600 text-white' : 'bg-slate-100 dark:bg-slate-800'" class="py-3 rounded-xl text-sm font-bold transition-all">Public</button>
            </div>
          </div>
        </div>
        <section class="space-y-3 rounded-2xl border border-slate-200 p-4 dark:border-slate-800">
          <div class="text-sm font-semibold text-slate-900 dark:text-slate-100">Shared with</div>
          <div v-if="roomInfo?.shared_with?.length" class="space-y-2">
            <div
              v-for="entry in roomInfo.shared_with"
              :key="entry.username"
              class="flex items-center justify-between gap-3 rounded-xl bg-slate-50 p-3 dark:bg-slate-800"
            >
              <div class="min-w-0">
                <div class="truncate text-sm font-medium text-slate-900 dark:text-slate-100">{{ entry.username }}</div>
                <div class="text-xs text-slate-500 dark:text-slate-400">{{ entry.can_write ? 'Can write' : 'Read only' }}</div>
              </div>
              <button class="rounded-full px-3 py-1 text-xs font-medium text-red-600 hover:bg-red-50 dark:text-red-300 dark:hover:bg-red-950/40" @click="unshareRoom(entry.username)">
                Remove
              </button>
            </div>
          </div>
          <div v-else class="text-sm text-slate-500 dark:text-slate-400">
            No shared users yet.
          </div>
        </section>
      </aside>
    </transition>
  </div>
</template>

<style scoped>
.btn-primary {
  background: linear-gradient(to right, #4f46e5, #6366f1);
  color: white;
  padding: 10px 20px;
  border-radius: 9999px;
  font-weight: 500;
  transition: all 0.2s;
}

.btn-primary:hover {
  transform: translateY(-1px);
  box-shadow: 0 10px 15px -3px rgb(79 70 229 / 0.3);
}

.slide-enter-active, .slide-leave-active {
  transition: transform 0.3s ease;
}
.slide-enter-from, .slide-leave-to {
  transform: translateX(100%);
}
</style>
