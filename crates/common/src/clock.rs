//! This module provides a trait to handle time.
//!
//! Here we re-define the [`slatedb_common::clock::DefaultSystemClock`] struct so that it
//! can be used as a [`backon::Sleeper`].

// Copyright 2024 Chris Riccomini

// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at

//     http://www.apache.org/licenses/LICENSE-2.0

// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
use std::{
    pin::Pin,
    time::{Duration, SystemTime},
};

use backon::Sleeper;
use chrono::{DateTime, Utc};
use common::clock::Clock as BufferClock;
pub use slatedb_common::clock::{SystemClock, SystemClockTicker};

#[derive(Debug)]
pub struct DefaultSystemClock {
    initial_ts: DateTime<Utc>,
    initial_instant: tokio::time::Instant,
}

impl DefaultSystemClock {
    pub fn new() -> Self {
        Self {
            initial_ts: Utc::now(),
            initial_instant: tokio::time::Instant::now(),
        }
    }
}

impl Default for DefaultSystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl SystemClock for DefaultSystemClock {
    fn now(&self) -> DateTime<Utc> {
        let elapsed = tokio::time::Instant::now().duration_since(self.initial_instant);
        self.initial_ts + elapsed
    }

    #[cfg(feature = "test-util")]
    fn advance<'a>(&'a self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(tokio::time::advance(duration))
    }

    fn sleep<'a>(&'a self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(tokio::time::sleep(duration))
    }

    fn ticker<'a>(&'a self, duration: Duration) -> SystemClockTicker<'a> {
        SystemClockTicker::new(self, duration)
    }
}

impl BufferClock for DefaultSystemClock {
    fn now(&self) -> SystemTime {
        SystemClock::now(self).into()
    }
}

impl Sleeper for DefaultSystemClock {
    type Sleep = tokio::time::Sleep;

    fn sleep(&self, dur: Duration) -> Self::Sleep {
        tokio::time::sleep(dur)
    }
}

#[cfg(feature = "test-util")]
#[derive(Debug)]
pub struct MockSystemClock(slatedb_common::clock::MockSystemClock);

#[cfg(feature = "test-util")]
impl MockSystemClock {
    pub fn new() -> Self {
        Self::with_time(0)
    }

    /// Creates a new mock system clock with the specified timestamp
    pub fn with_time(ts_millis: i64) -> Self {
        Self(slatedb_common::clock::MockSystemClock::with_time(ts_millis))
    }

    /// Sets the current timestamp of the mock system clock
    pub fn set(&self, ts_millis: i64) {
        self.0.set(ts_millis);
    }
}

#[cfg(feature = "test-util")]
impl SystemClock for MockSystemClock {
    fn now(&self) -> DateTime<Utc> {
        self.0.now()
    }

    fn advance<'a>(&'a self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        self.0.advance(duration)
    }

    fn sleep<'a>(&'a self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        self.0.sleep(duration)
    }

    fn ticker<'a>(&'a self, duration: Duration) -> SystemClockTicker<'a> {
        self.0.ticker(duration)
    }
}

#[cfg(feature = "test-util")]
impl BufferClock for MockSystemClock {
    fn now(&self) -> SystemTime {
        SystemClock::now(self).into()
    }
}

#[cfg(feature = "test-util")]
impl<'a: 'static> Sleeper for &'a MockSystemClock {
    type Sleep = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

    fn sleep(&self, dur: Duration) -> Self::Sleep {
        self.0.sleep(dur)
    }
}

#[cfg(feature = "test-util")]
impl Default for MockSystemClock {
    fn default() -> Self {
        Self::new()
    }
}
