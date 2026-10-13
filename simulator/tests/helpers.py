from tohaku_sim.world.cards import Bin, Card, Issuer


def make_card(network="visa", country="VN", good="heron", bad="ibis", card_type="credit") -> Card:
    issuer = Issuer("iss_test", "Test Issuer", country, good, bad)
    return Card(Bin("412345", issuer, network), "0000", "01", "2030", card_type, "f" * 32)
