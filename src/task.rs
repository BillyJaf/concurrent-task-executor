use std::marker::PhantomData;

pub(crate) struct Task {}

pub struct TaskHandle<R> {
    _marker: PhantomData<R>,
}
