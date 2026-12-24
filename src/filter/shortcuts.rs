//! Short forms of common rules, written in terms of the others.

use super::Filter;

impl Filter<'_> {
    /// Keeps only the events of these activities.
    ///
    /// Short for `keep(|log| log.events().with_activities(names))`. The log must
    /// declare all of them. An empty list keeps nothing.
    pub fn keep_activities(&self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.keep(|log| log.events().with_activities(names))
    }

    /// Removes the events of these activities.
    ///
    /// The log must declare all of them.
    pub fn remove_activities(&self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.remove(|log| log.events().with_activities(names))
    }

    /// Keeps only the objects of these types.
    ///
    /// Short for `keep(|log| log.objects().with_otypes(names))`. The log must
    /// declare all of them. An empty list keeps nothing.
    pub fn keep_otypes(&self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.keep(|log| log.objects().with_otypes(names))
    }

    /// Removes the objects of these types.
    ///
    /// The log must declare all of them.
    pub fn remove_otypes(&self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.remove(|log| log.objects().with_otypes(names))
    }
}
