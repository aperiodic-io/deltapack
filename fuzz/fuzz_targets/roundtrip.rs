//! Any target against any base rebuilds byte for byte.
#![no_main]

use libfuzzer_sys::fuzz_target;
use deltapack::codec;

fuzz_target!(|input: (&[u8], &[u8])| {
    let (base, target) = input;
    let (bh, th) = (codec::hash(base), codec::hash(target));
    for delta in [codec::encode(base, &bh, target, &th), codec::encode_v1(base, &bh, target, &th)] {
        let (header, frame) = codec::parse(&delta, usize::MAX).unwrap();
        assert_eq!((header.base, header.target), (bh, th));
        assert_eq!(codec::apply(base, &header, frame).unwrap(), target);
    }
});
