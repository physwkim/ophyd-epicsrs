use epics_rs::ca::client::ConnectionEvent;

/// What a callback is handed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Delivery {
    Connection(bool),
    Access(bool, bool),
}

struct Slot<C> {
    callback: C,
    /// Not yet handed the state folded before it was registered.
    owes_state: bool,
}

/// The state folded from every event a channel sent, and the callbacks it is
/// delivered to. One task, holding the receiver the channel was created
/// with, folds and delivers, so a callback sees each transition once and in
/// order whether it was registered before or after the event.
pub(crate) struct ConnSlots<C> {
    connected: bool,
    access: Option<(bool, bool)>,
    on_connection: Option<Slot<C>>,
    on_access: Option<Slot<C>>,
}

impl<C: Clone> ConnSlots<C> {
    pub(crate) fn new() -> Self {
        Self {
            connected: false,
            access: None,
            on_connection: None,
            on_access: None,
        }
    }

    pub(crate) fn set_connection_callback(&mut self, callback: Option<C>) {
        self.on_connection = callback.map(|callback| Slot {
            callback,
            owes_state: true,
        });
    }

    pub(crate) fn set_access_callback(&mut self, callback: Option<C>) {
        self.on_access = callback.map(|callback| Slot {
            callback,
            owes_state: true,
        });
    }

    /// Fold `event`, then return what each callback is owed: one registered
    /// since the last step gets the folded state, `event` included, rights
    /// ahead of the connection as a connect sends them; the others get
    /// `event`.
    pub(crate) fn step(&mut self, event: Option<ConnectionEvent>) -> Vec<(C, Delivery)> {
        match event {
            Some(ConnectionEvent::Connected) => self.connected = true,
            Some(ConnectionEvent::Disconnected) => self.connected = false,
            Some(ConnectionEvent::AccessRightsChanged { read, write }) => {
                self.access = Some((read, write))
            }
            Some(ConnectionEvent::NativeTypeChanged { .. }) | None => {}
        }
        let mut out = Vec::new();
        if let Some(slot) = &mut self.on_access {
            if std::mem::take(&mut slot.owes_state) {
                if let Some((read, write)) = self.access {
                    out.push((slot.callback.clone(), Delivery::Access(read, write)));
                }
            } else if let Some(ConnectionEvent::AccessRightsChanged { read, write }) = event {
                out.push((slot.callback.clone(), Delivery::Access(read, write)));
            }
        }
        if let Some(slot) = &mut self.on_connection {
            if std::mem::take(&mut slot.owes_state) {
                if self.connected {
                    out.push((slot.callback.clone(), Delivery::Connection(true)));
                }
            } else if let Some(ConnectionEvent::Connected | ConnectionEvent::Disconnected) = event {
                out.push((slot.callback.clone(), Delivery::Connection(self.connected)));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RIGHTS: ConnectionEvent = ConnectionEvent::AccessRightsChanged {
        read: true,
        write: false,
    };

    fn connect(s: &mut ConnSlots<u8>) -> Vec<(u8, Delivery)> {
        let mut out = s.step(Some(RIGHTS));
        out.extend(s.step(Some(ConnectionEvent::Connected)));
        out
    }

    #[test]
    fn callbacks_registered_before_the_connect_get_its_events() {
        let mut s = ConnSlots::new();
        s.set_connection_callback(Some(1));
        s.set_access_callback(Some(2));
        assert!(s.step(None).is_empty());
        assert_eq!(
            connect(&mut s),
            [
                (2, Delivery::Access(true, false)),
                (1, Delivery::Connection(true))
            ]
        );
    }

    #[test]
    fn callbacks_registered_after_the_connect_get_its_state_once() {
        let mut s = ConnSlots::new();
        assert!(connect(&mut s).is_empty());
        s.set_connection_callback(Some(1));
        s.set_access_callback(Some(2));
        assert_eq!(
            s.step(None),
            [
                (2, Delivery::Access(true, false)),
                (1, Delivery::Connection(true))
            ]
        );
        assert!(s.step(None).is_empty());
        assert_eq!(
            s.step(Some(ConnectionEvent::Disconnected)),
            [(1, Delivery::Connection(false))]
        );
    }

    #[test]
    fn an_event_folded_with_a_registration_is_delivered_once() {
        let mut s = ConnSlots::new();
        s.step(Some(ConnectionEvent::Connected));
        s.set_access_callback(Some(2));
        assert_eq!(s.step(Some(RIGHTS)), [(2, Delivery::Access(true, false))]);
        assert!(s.step(None).is_empty());
    }
}
