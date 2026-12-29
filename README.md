# task
Scheduled tasks with Mongoose

## Getting Started

Requires Node >= 14 and Mongoose >= 6.7.0

```javascript
const mongoose = require('mongoose');

// Task is a Mongoose model that has several helpful methods and statics
// for working with scheduled tasks.
const Task = require('@mongoosejs/task')();

// Register a handler for a named task and start polling for `sayHello` tasks
Task.registerHandler('sayHello', function sayHello() {
  console.log('Hello, World!');
});
Task.startPolling();

// Will print 'Hello, World!' after approximately 1 second
await Task.schedule('sayHello', new Date(Date.now() + 1000));
```

## Polling Options

You can pass `getCurrentTime()` to `startPolling()` to supply a custom clock for polling,
which is useful for demos or tests that advance time automatically.

```javascript
let currentTime = new Date('2023-06-01T00:00:00.000Z');

Task.startPolling({
  getCurrentTime: () => new Date(currentTime)
});

currentTime = new Date(currentTime.valueOf() + 60_000);
```

## Scheduling on Startup

`Task.registerHandler()` only registers a function. `Task.startPolling()` immediately
checks for pending tasks with a registered handler and `scheduledAt <= now`.
Even a task scheduled months ago can run if it has no `schedulingTimeoutAt`.
`Task.schedule()` sets this deadline to 10 minutes after `scheduledAt` by default.
A direct `findOneAndUpdate()` does not set a deadline automatically.
After the deadline, polling marks the task as `scheduling_timed_out` and skips
the handler.

When scheduling on each startup, filtering by `{ name, status: 'pending' }`
can create a new copy of a completed task or move its next repeat back into
the past. Instead, match the name and exact date regardless of status, and
use `$setOnInsert` to leave an existing occurrence alone. For example, one
worker can schedule this year's and next year's reminders on startup.

```javascript
function scheduleReminder(year) {
  // Use the same instant on every worker, September 21 at 19:00 UTC.
  const scheduledAt = new Date(Date.UTC(year, 8, 21, 19));
  const schedulingTimeoutAt = new Date(scheduledAt.valueOf() + 10 * 60 * 1000);
  return Task.findOneAndUpdate(
    { name: 'september', scheduledAt },
    { $setOnInsert: { status: 'pending', schedulingTimeoutAt } },
    { upsert: true }
  );
}

Task.registerHandler('september', function() {
  console.log('Happy September 21!');
});

const year = new Date().getUTCFullYear();
await scheduleReminder(year);
await scheduleReminder(year + 1);
Task.startPolling();
```

Call `scheduleReminder()` for each additional year. Using UTC calendar dates
avoids drift across time zones and leap years. For a fixed interval, put
`repeatAfterMS` in `$setOnInsert` and reuse the original `scheduledAt` on restart.

## Params

The 3rd parameter to `Task.schedule()` is the object passed to the handler.

```javascript
Task.registerHandler('sayHello', function sayHello(params) {
  console.log(`Hello, ${params.name}!`);
});

// Will print 'Hello, Friend!' after approximately 1 second
await Task.schedule(
  'sayHello',
  new Date(Date.now() + 1000),
  { name: 'Friend' }
);
```

## Repeating Tasks

The 4th parameter to `Task.schedule()` can be a fixed interval in milliseconds, `repeatAfterMS`.
The next task is scheduled for the original `scheduledAt` plus `repeatAfterMS`.

```javascript
Task.registerHandler('sayHello', function sayHello(params) {
  console.log(`Hello, ${params.name}!`);
});

// Will print 'Hello, Friend!' every 5 seconds, after a 1 second
// initial delay
await Task.schedule(
  'sayHello',
  new Date(Date.now() + 1000),
  { name: 'Friend' },
  5000
);
```
